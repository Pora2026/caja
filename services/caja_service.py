from datetime import date, datetime
from typing import Optional


# Desde agosto de 2026, las ventas del turno descuentan la caja inicial.
# Los meses anteriores conservan la formula historica para no alterar
# cierres contables ya realizados.
SALES_FORMULA_V2_FROM = date(2026, 8, 1)


def expenses_total(shift_id: int, expense_model) -> int:
    return sum(int(e.amount or 0) for e in expense_model.query.filter_by(shift_id=shift_id).all())


def cash_final_value(s, shift_close_model) -> int:
    try:
        c = shift_close_model.query.filter_by(shift_id=s.id).first()
        return int(c.ending_cash or 0) if c else 0
    except Exception:
        return 0


def cash_bruto(s, shift_close_model, cash_final: Optional[int] = None) -> int:
    retirado = int(getattr(s, "sales_cash", 0) or 0)
    if cash_final is None:
        cash_final = cash_final_value(s, shift_close_model)
    return retirado + int(cash_final or 0)


def cash_neto(s) -> int:
    """Efectivo retirado menos la caja inicial del turno."""
    return int(getattr(s, "sales_cash", 0) or 0) - int(getattr(s, "opening_cash", 0) or 0)


def _uses_sales_formula_v2(s) -> bool:
    """Indica si al turno le corresponde la formula vigente desde 01/08/2026."""
    shift_day = getattr(s, "day", None)

    if isinstance(shift_day, datetime):
        shift_day = shift_day.date()
    elif isinstance(shift_day, str):
        try:
            shift_day = date.fromisoformat(shift_day[:10])
        except ValueError:
            return False

    return isinstance(shift_day, date) and shift_day >= SALES_FORMULA_V2_FROM


def calc_ingreso_bruto(s, egresos: int, shift_close_model, cash_final: Optional[int] = None) -> int:
    total = (
        cash_bruto(s, shift_close_model, cash_final)
        + int(getattr(s, "sales_mp", 0) or 0)
        + int(getattr(s, "sales_pya", 0) or 0)
        + int(getattr(s, "sales_rappi", 0) or 0)
        + int(getattr(s, "sales_bna", 0) or 0)
        + int(egresos or 0)
    )

    if _uses_sales_formula_v2(s):
        total -= int(getattr(s, "opening_cash", 0) or 0)

    return total


def calc_ingreso_neto(s, shift_close_model, expense_model, egresos=None, cash_final=None) -> int:
    if egresos is None:
        egresos = expenses_total(s.id, expense_model)

    return calc_ingreso_bruto(
        s,
        egresos,
        shift_close_model,
        cash_final
    ) - int(egresos or 0)


def calc_ending_calc(cash_final: int, withdrawn: int) -> int:
    return int(cash_final or 0)