from datetime import datetime


def build_caja_backup_payload(
    *,
    Shift,
    CashExpense,
    ShiftClose,
    cash_bruto,
    exported_at=None,
):
    """
    Construye un backup completo y restaurable con el mismo contrato
    que /caja/export/json.

    Shift.sales_cash conserva su semántica histórica: RETIRADO.
    El campo JSON sales_cash representa efectivo bruto = retirado + caja final.
    """
    shifts = Shift.query.order_by(Shift.day.asc(), Shift.turn.asc()).all()
    expenses = CashExpense.query.order_by(CashExpense.created_at.asc()).all()
    closes = ShiftClose.query.order_by(ShiftClose.created_at.asc()).all()

    shift_lookup = {s.id: s for s in shifts}
    close_lookup = {c.shift_id: c for c in closes}

    shifts_payload = []
    for s in shifts:
        c = close_lookup.get(s.id)
        cash_final = int(c.ending_cash or 0) if c else 0
        shifts_payload.append(
            {
                "day": s.day.isoformat(),
                "turn": s.turn,
                "responsible": s.responsible,
                "opening_cash": int(s.opening_cash or 0),
                "retirado": int(s.sales_cash or 0),
                "cash_final": cash_final,
                "sales_cash": int(cash_bruto(s, cash_final=cash_final)),
                "sales_mp": int(s.sales_mp or 0),
                "sales_pya": int(getattr(s, "sales_pya", 0) or 0),
                "sales_rappi": int(getattr(s, "sales_rappi", 0) or 0),
                "sales_bna": int(getattr(s, "sales_bna", 0) or 0),
                "delivery_data_json": s.delivery_data_json,
                "hour_shift": s.hour_shift,
                "hour_in": s.hour_in,
                "hour_out": s.hour_out,
                "status": s.status,
                "closed_at": s.closed_at.isoformat() if s.closed_at else None,
            }
        )

    expenses_payload = []
    for e in expenses:
        sh = shift_lookup.get(e.shift_id)
        expenses_payload.append(
            {
                "shift_day": sh.day.isoformat() if sh else None,
                "shift_turn": sh.turn if sh else None,
                "category": e.category,
                "amount": int(e.amount or 0),
                "note": e.note,
                "created_at": e.created_at.isoformat() if e.created_at else None,
            }
        )

    closes_payload = []
    for c in closes:
        sh = shift_lookup.get(c.shift_id)
        closes_payload.append(
            {
                "shift_day": sh.day.isoformat() if sh else None,
                "shift_turn": sh.turn if sh else None,
                "withdrawn_cash": int(c.withdrawn_cash or 0),
                "ending_calc": int(c.ending_calc or 0),
                "ending_cash": int(c.ending_cash or 0),
                "difference": int(c.difference or 0),
                "note": c.note,
                "close_ok": int(c.close_ok or 1),
                "created_at": c.created_at.isoformat() if c.created_at else None,
                "edited_by": c.edited_by,
                "edited_at": c.edited_at.isoformat() if c.edited_at else None,
                "edit_reason": c.edit_reason,
                "edit_count": int(c.edit_count or 0),
            }
        )

    stamp = exported_at or datetime.utcnow()

    return {
        "type": "caja_backup",
        "version": 1,
        "exported_at": stamp.isoformat(),
        "range": {
            "start": None,
            "end": None,
        },
        "shifts": shifts_payload,
        "expenses": expenses_payload,
        "closes": closes_payload,
    }
