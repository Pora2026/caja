"""Importa el reporte de pedidos de PedidosYa (CSV del portal) y lo cruza con las ventas cargadas en Caja."""
from __future__ import annotations

import csv
import io
import unicodedata
from datetime import date, datetime

from extensions import db
from models.apps import AppOrder

_ready = {"ok": False}


def ensure_tables() -> None:
    if not _ready["ok"]:
        AppOrder.__table__.create(bind=db.engine, checkfirst=True)
        _ready["ok"] = True


def _key(txt: str) -> str:
    t = unicodedata.normalize("NFKD", str(txt or "")).encode("ascii", "ignore").decode().lower()
    return "".join(ch for ch in t if ch.isalnum())


def _num(v) -> float:
    s = str(v or "").strip().replace("$", "").replace(" ", "")
    if not s:
        return 0.0
    if "," in s:
        s = s.replace(".", "").replace(",", ".")
    try:
        return float(s)
    except ValueError:
        return 0.0


COLS = {
    "order_no": "nrodepedido", "status": "estadodelpedido", "ordered_at": "fechadelpedido", "pay_type": "formadepago",
    "has_claim": "tienealgunreclamo", "claim": "motivodelreclamo", "gross": "totalparcial",
    "tax": "impuesto", "online_fee": "comisionporpagoenlinea", "disc": "descuentofinanciadoporusted",
    "voucher": "valefinanciadoporusted", "commission": "comision", "ops": "gastosoperativos",
    "ads": "costesdepublicidad", "mkt": "totaldecostesdemarketing", "wait": "tarifaporespera",
    "cancel": "tarifadecancelacionevitable", "net": "ingresoestimado",
    "cash": "montoenefectivoyacobradoporellocal", "owed": "montoadeudadoapedidosya", "payout": "importedepago",
    "items": "articulosdelpedido",
}


def parse_pedidosya(raw: bytes) -> list[dict]:
    text = None
    for enc in ("utf-8-sig", "latin-1"):
        try:
            text = raw.decode(enc)
            break
        except UnicodeDecodeError:
            continue
    rows = list(csv.reader(io.StringIO(text or "")))
    if not rows:
        raise ValueError("El archivo está vacío.")
    head = {_key(h): i for i, h in enumerate(rows[0])}
    if COLS["order_no"] not in head or COLS["gross"] not in head:
        raise ValueError("No parece el reporte de pedidos de PedidosYa (falta 'Nro de pedido' o 'Total parcial'). "
                         "Bajalo en CSV desde el portal.")

    def g(r, k):
        i = head.get(COLS[k])
        return r[i] if i is not None and i < len(r) else ""

    out = []
    for r in rows[1:]:
        if not any(x.strip() for x in r):
            continue
        no = g(r, "order_no").strip()
        try:
            when = datetime.strptime(g(r, "ordered_at").strip()[:16], "%Y-%m-%d %H:%M")
        except ValueError:
            continue
        gross, net = _num(g(r, "gross")), _num(g(r, "net"))
        o = {"order_no": no, "ordered_at": when, "day": when.date(), "status": g(r, "status")[:30],
             "pay_type": g(r, "pay_type")[:30],
             "claim": (g(r, "claim") or ("Sí" if _key(g(r, "has_claim")) == "si" else ""))[:150],
             "gross": gross, "own_discount": _num(g(r, "disc")) + _num(g(r, "voucher")),
             "commission": _num(g(r, "commission")) + _num(g(r, "ops")) + _num(g(r, "wait")) + _num(g(r, "cancel")),
             "online_fee": _num(g(r, "online_fee")), "marketing": _num(g(r, "ads")) + _num(g(r, "mkt")),
             "tax": _num(g(r, "tax")), "net": net, "cash_collected": _num(g(r, "cash")), "owed": _num(g(r, "owed")),
             "payout": _num(g(r, "payout")), "items": g(r, "items")[:400]}
        known = o["own_discount"] + o["commission"] + o["online_fee"] + o["marketing"] + o["tax"]
        o["other"] = round(gross - net - known, 2)  # reclamos, reembolsos y lo que no tiene columna propia
        out.append(o)
    if not out:
        raise ValueError("El archivo no trae pedidos.")
    return out


def import_rows(rows: list[dict], app: str = "PEDIDOSYA") -> tuple[int, int]:
    ensure_tables()
    new = upd = 0
    for o in rows:
        r = AppOrder.query.filter_by(app=app, order_no=o["order_no"]).first()
        if r is None:
            r = AppOrder(app=app, order_no=o["order_no"])
            db.session.add(r)
            new += 1
        else:
            upd += 1
        for k, v in o.items():
            setattr(r, k, v)
        r.imported_at = datetime.utcnow()
    db.session.commit()
    return new, upd


def report(start: date, end: date, app: str = "PEDIDOSYA") -> dict:
    """Pedidos del período, totales y cruce con las ventas de Caja (mismo día y mismo importe)."""
    from models.pos import PosSale
    from services.pos_service import ensure_tables as ensure_pos

    ensure_tables()
    ensure_pos()
    orders = (AppOrder.query.filter(AppOrder.app == app, AppOrder.day >= start, AppOrder.day <= end)
              .order_by(AppOrder.ordered_at.asc()).all())
    sales = (PosSale.query.filter(PosSale.channel == app, PosSale.status == "OK", PosSale.day >= start,
                                  PosSale.day <= end).all())
    free = {s.id: s for s in sales}
    rows = []
    for o in orders:
        cancelled = "cancel" in _key(o.status) or "rechaz" in _key(o.status)
        match = None
        if not cancelled:
            cands = [s for s in free.values() if s.day == o.day and abs(int(s.total or 0) - round(o.gross)) <= 1]
            if cands:
                match = min(cands, key=lambda s: abs((s.created_at or o.ordered_at) - o.ordered_at).total_seconds())
                free.pop(match.id)
        lost = o.gross - o.net
        rows.append({"o": o, "match": match, "cancelled": cancelled, "lost": lost,
                     "kept_pct": round(o.net * 100 / o.gross, 1) if o.gross else 0.0})
    valid = [r["o"] for r in rows if not r["cancelled"]]
    tot = {k: round(sum(getattr(o, k) or 0 for o in valid), 2)
           for k in ("gross", "own_discount", "commission", "online_fee", "marketing", "tax", "other", "net",
                     "cash_collected", "owed", "payout")}
    tot["deposit"] = round(tot["payout"] - tot["owed"], 2)
    tot["kept_pct"] = round(tot["net"] * 100 / tot["gross"], 1) if tot["gross"] else 0.0
    return {"rows": rows, "tot": tot, "count": len(valid), "missing": [r for r in rows if not r["match"] and not r["cancelled"]],
            "extra": sorted(free.values(), key=lambda s: s.created_at or datetime.min)}


def last_range(app: str = "PEDIDOSYA") -> tuple[date | None, date | None]:
    ensure_tables()
    first = db.session.query(db.func.min(AppOrder.day)).filter(AppOrder.app == app).scalar()
    last = db.session.query(db.func.max(AppOrder.day)).filter(AppOrder.app == app).scalar()
    return first, last
