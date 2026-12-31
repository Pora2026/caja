"""Estimacion de horas para liquidar por adelantado y control contra lo real."""
from __future__ import annotations

TOLERANCE_MIN = 5  # diferencia minima (en minutos) que dispara el aviso


def parse_hours(text) -> int | None:
    """'9:10' -> 550 minutos. '5' -> 300. '' -> None. Texto invalido -> ValueError."""
    s = (text or "").strip().lower().replace("hs", "").replace("h", ":").replace(",", ".").strip()
    if not s:
        return None
    if s.endswith(":"):
        s += "00"
    try:
        if ":" in s:
            h, m = s.split(":", 1)
            hours, mins = int(h or 0), int(m or 0)
            if not 0 <= mins < 60:
                raise ValueError
        else:
            val = float(s)
            hours, mins = int(val), int(round((val - int(val)) * 60))
        total = hours * 60 + mins
    except ValueError:
        raise ValueError(f"Horas invalidas: {text!r}") from None
    if total < 0 or total > 16 * 60:
        raise ValueError(f"Horas fuera de rango: {text!r}")
    return total


def fmt_hours(minutes: int) -> str:
    minutes = int(minutes or 0)
    return f"{minutes // 60}:{minutes % 60:02d}"


def compute_adjustment(est_min: int, real_min: int, cons_amount: int, rate: float,
                       tolerance: int = TOLERANCE_MIN) -> dict:
    """Diferencia entre lo estimado (ya pagado) y lo real.

    amount > 0: se le debe al colaborador. amount < 0: debe el colaborador.
    Los consumos del dia no se vieron al liquidar, asi que se descuentan.
    """
    diff = int(real_min or 0) - int(est_min or 0)
    hours_amount = int(round(diff / 60.0 * float(rate or 0)))
    cons = int(cons_amount or 0)
    return {
        "diff_min": diff,
        "hours_amount": hours_amount,
        "cons": cons,
        "amount": hours_amount - cons,
        "alert": abs(diff) >= tolerance or cons > 0,
    }