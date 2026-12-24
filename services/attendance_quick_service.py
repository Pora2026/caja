"""Carga rápida de asistencia: semana en una pantalla y marcas desde el celular.

La lógica de horas pagables sigue en AttendanceCoreService. Este módulo sólo
decide qué escribir en Attendance según la elección rápida del administrador
o la marca del colaborador.
"""
from __future__ import annotations

import hashlib
import hmac
from datetime import date, datetime, timedelta, timezone
from typing import Iterable, Optional

# Argentina no usa horario de verano: UTC-3 fijo, igual que Mayoristas.
LOCAL_TZ = timezone(timedelta(hours=-3))

SLOT_FIELDS = ("morning_in", "morning_out", "afternoon_in", "afternoon_out")
SLOT_LABELS = {
    "morning_in": "Entrada mañana",
    "morning_out": "Salida mañana",
    "afternoon_in": "Entrada tarde",
    "afternoon_out": "Salida tarde",
}

# Elecciones de la planilla semanal. KEEP = no tocar lo ya cargado.
QUICK_CHOICES = (
    ("OK", "Según horario"),
    ("Inasistencia", "Inasistencia"),
    ("Vacaciones", "Vacaciones"),
    ("Curso", "Curso"),
    ("Examen", "Examen"),
    ("Licencia paga", "Licencia paga"),
    ("Delivery", "Delivery"),
)
QUICK_VALUES = {value for value, _label in QUICK_CHOICES}
QUICK_NOVELTIES = QUICK_VALUES - {"OK"}

# Minutos mínimos entre dos marcas, para evitar el doble toque.
MIN_MINUTES_BETWEEN_MARKS = 3


# Modelos de horario para la planificación semanal: (texto, layout, mi, mo, ai, ao).
SCHEDULE_PRESETS = {
    "CORTADO_A": ("Cortado 12:30", "CORTADO", "07:55", "12:30", "15:55", "20:30"),
    "CORTADO_B": ("Cortado 13:00", "CORTADO", "07:55", "13:00", "16:55", "21:00"),
    "CORRIDO": ("Corrido", "CORRIDO", "07:55", "17:05", "", ""),
    "MANANA": ("Mañana", "CORRIDO", "07:55", "13:00", "", ""),
    "TARDE": ("Tarde", "CORRIDO", "", "", "15:55", "21:00"),
    "FRANCO": ("Franco", "OFF", "", "", "", ""),
}
PRESET_ORDER = ("CORTADO_A", "CORTADO_B", "CORRIDO", "MANANA", "TARDE", "FRANCO")
EARLY_SHIFT_MIN = 30


def _shift_time(value: str, minutes: int) -> str:
    hh, mm = value.split(":")
    total = int(hh) * 60 + int(mm) + minutes
    return f"{total // 60:02d}:{total % 60:02d}"


def preset_times(code: str, early: bool = False) -> dict:
    """Horario de un modelo. 'Temprano' adelanta 30 min la entrada y la salida
    de la mañana; la tarde queda igual."""
    _label, layout, mi, mo, ai, ao = SCHEDULE_PRESETS[code]
    if early and mi:
        mi = _shift_time(mi, -EARLY_SHIFT_MIN)
        mo = _shift_time(mo, -EARLY_SHIFT_MIN)
    return {"layout": layout, "morning_in": mi, "morning_out": mo,
            "afternoon_in": ai, "afternoon_out": ao}


def _signature(data: dict) -> tuple:
    layout = (data.get("layout") or "").upper()
    if layout == "OFF" or not any(data.get(f) for f in SLOT_FIELDS):
        return ("OFF", "", "", "", "")
    return (layout, data.get("morning_in") or "", data.get("morning_out") or "",
            data.get("afternoon_in") or "", data.get("afternoon_out") or "")


def detect_preset(data: dict) -> tuple[str, bool]:
    """Devuelve (modelo, temprano) de un horario guardado, o ('CUSTOM', False)."""
    sig = _signature(data or {})
    for code in PRESET_ORDER:
        for early in (False, True):
            if early and not SCHEDULE_PRESETS[code][2]:
                continue
            if _signature(preset_times(code, early)) == sig:
                return code, early
    return "CUSTOM", False


# ---------------------------------------------------------------------------
# Quincena: de lunes a sábado (2 semanas); se paga el sábado e incluye ese día.
# ---------------------------------------------------------------------------
PAY_ANCHOR = date(2027, 1, 2)  # primer sábado de pago con las reglas nuevas
TARDIES_PER_DISCOUNT = 3       # cada 3 tardanzas en el mes
HALF_DAY_DISCOUNT_MIN = 275    # se descuenta medio día (9:10 / 2 = 4:35)
JUSTIFIED_NOVELTIES = ("Razones particulares", "Enfermedad", "Examen", "Licencia paga", "Vacaciones")


def fortnight_for(d: date) -> tuple[date, date]:
    """(lunes de inicio, sábado de pago) de la quincena que contiene d."""
    diff = (d - PAY_ANCHOR).days
    k = -((-diff) // 14)  # redondeo hacia arriba
    end = PAY_ANCHOR + timedelta(days=14 * k)
    return end - timedelta(days=12), end


def tardy_discount_days(tardy_days: Iterable[date]) -> set[date]:
    """Días en que corresponde descontar medio día: la 3.ª, 6.ª... tardanza de cada mes."""
    by_month: dict[tuple[int, int], list[date]] = {}
    for d in sorted(set(tardy_days)):
        by_month.setdefault((d.year, d.month), []).append(d)
    out = set()
    for days in by_month.values():
        for i, d in enumerate(days, start=1):
            if i % TARDIES_PER_DISCOUNT == 0:
                out.add(d)
    return out


# ---------------------------------------------------------------------------
# QR del local: un código que cambia cada minuto y vale unos pocos minutos.
# ---------------------------------------------------------------------------
QR_STEP_SECONDS = 60
QR_MAX_AGE_STEPS = 3  # el código del minuto actual y los 2 anteriores


def _qr_sig(secret: str, step: int) -> str:
    raw = hmac.new((secret or "").encode("utf-8"), f"qr-asistencia:{step}".encode("utf-8"), hashlib.sha256)
    return raw.hexdigest()[:16]


def qr_token(secret: str, now_ts: float) -> str:
    step = int(now_ts // QR_STEP_SECONDS)
    return f"{step}.{_qr_sig(secret, step)}"


def qr_token_valid(secret: str, token: str, now_ts: float) -> bool:
    if not secret or not token or "." not in token:
        return False
    step_txt, sig = token.split(".", 1)
    if not step_txt.isdigit():
        return False
    step = int(step_txt)
    current = int(now_ts // QR_STEP_SECONDS)
    if not (current - QR_MAX_AGE_STEPS < step <= current):
        return False
    return hmac.compare_digest(sig, _qr_sig(secret, step))


def qr_svg(text: str, size: int = 320) -> str:
    """SVG del QR usando reportlab, que ya es dependencia del programa."""
    from reportlab.graphics import renderSVG
    from reportlab.graphics.barcode.qr import QrCodeWidget
    from reportlab.graphics.shapes import Drawing

    widget = QrCodeWidget(text)
    x0, y0, x1, y1 = widget.getBounds()
    drawing = Drawing(size, size, transform=[size / (x1 - x0), 0, 0, size / (y1 - y0), 0, 0])
    drawing.add(widget)
    svg = renderSVG.drawToString(drawing)
    start = svg.find("<svg")
    return svg[start:] if start >= 0 else svg


def local_now() -> datetime:
    return datetime.now(LOCAL_TZ).replace(tzinfo=None)


def local_today() -> date:
    return local_now().date()


def week_monday(d: date) -> date:
    return d - timedelta(days=d.weekday())


def week_days(monday: date) -> list[date]:
    """Lunes a sábado: el local no abre los domingos."""
    return [monday + timedelta(days=i) for i in range(6)]


def planned_slots(expected: dict, layout: str) -> list[str]:
    """Marcas que corresponden al día según el horario previsto."""
    expected = expected or {}
    layout = (layout or "").upper()
    if layout in ("OFF", "SIN_TURNO", ""):
        return []
    has_morning = bool(expected.get("morning_in") or expected.get("morning_out"))
    has_afternoon = bool(expected.get("afternoon_in") or expected.get("afternoon_out"))
    if layout == "CORTADO" or (has_morning and has_afternoon and layout != "CORRIDO"):
        return list(SLOT_FIELDS)
    if has_morning:
        return ["morning_in", "morning_out"]
    if has_afternoon:
        return ["afternoon_in", "afternoon_out"]
    return []


def next_slot(slots: Iterable[str], done: Iterable[str]) -> Optional[str]:
    done_set = set(done)
    for slot in slots:
        if slot not in done_set:
            return slot
    return None


def _to_min(value: Optional[str]) -> Optional[int]:
    try:
        hh, mm = (value or "").split(":")
        return int(hh) * 60 + int(mm)
    except ValueError:
        return None


def choose_slot(slots: list[str], done: Iterable[str], expected: dict, now: datetime) -> Optional[str]:
    """Próxima marca según el orden y la hora.

    En jornada cortada, pasada la mitad del corte del mediodía ya no se ofrecen
    las marcas de la mañana: si alguien se olvidó de marcar, el encargado lo
    corrige, pero la marca de la tarde no queda guardada como de la mañana.
    """
    done_set = set(done)
    if "afternoon_in" in slots and "morning_out" in slots:
        mo = _to_min((expected or {}).get("morning_out"))
        ai = _to_min((expected or {}).get("afternoon_in"))
        if mo is not None and ai is not None:
            midpoint = (mo + ai) // 2
            if now.hour * 60 + now.minute >= midpoint:
                slots = [s for s in slots if s.startswith("afternoon")]
    nxt = next_slot(slots, done_set)
    # Si falta la entrada pero ya pasó la mitad del turno, se ofrece la salida:
    # quien se olvidó de marcar al entrar puede marcar al irse. La entrada
    # queda vacía para que el encargado la revise.
    if nxt in ("morning_in", "afternoon_in"):
        out_slot = nxt.replace("_in", "_out")
        start = _to_min((expected or {}).get(nxt))
        end = _to_min((expected or {}).get(out_slot))
        if out_slot in slots and out_slot not in done_set and start is not None and end is not None:
            if now.hour * 60 + now.minute >= (start + end) // 2:
                return out_slot
    return nxt


def missing_entries(slots: list[str], done: Iterable[str]) -> list[str]:
    """Entradas sin marcar en turnos cuya salida sí se marcó."""
    done_set = set(done)
    return [s for s in ("morning_in", "afternoon_in")
            if s in slots and s not in done_set and s.replace("_in", "_out") in done_set]


def plan_text(expected: dict, layout: str) -> str:
    """Texto corto del horario previsto: '07:55-12:30 / 15:55-20:30'."""
    slots = planned_slots(expected, layout)
    if not slots:
        return "Franco"
    parts = []
    if "morning_in" in slots:
        parts.append(f"{expected.get('morning_in') or '?'}-{expected.get('morning_out') or '?'}")
    if "afternoon_in" in slots:
        parts.append(f"{expected.get('afternoon_in') or '?'}-{expected.get('afternoon_out') or '?'}")
    return " / ".join(parts)


def _fill_planned_times(row, expected: dict, slots: list[str]) -> None:
    """Completa las horas faltantes con las previstas y limpia las que no aplican.

    Las horas ya cargadas (por ejemplo, marcas del celular) se respetan.
    """
    for field in SLOT_FIELDS:
        if field in slots:
            if not (getattr(row, field, None) or "").strip():
                setattr(row, field, expected.get(field) or None)
        else:
            setattr(row, field, None)


def apply_quick_choice(row, choice: str, expected: dict, layout: str) -> bool:
    """Aplica la elección de la planilla semanal. Devuelve True si cambió algo."""
    choice = (choice or "").strip()
    if choice not in QUICK_VALUES:
        return False

    before = tuple(getattr(row, f, None) for f in SLOT_FIELDS) + (
        getattr(row, "novelty", None),
        int(getattr(row, "novelty_minutes", 0) or 0),
    )
    slots = planned_slots(expected, layout)

    if choice in ("OK", "Curso"):
        row.novelty = None if choice == "OK" else "Curso"
        row.novelty_minutes = 0
        _fill_planned_times(row, expected, slots)
    elif choice in ("Examen", "Licencia paga"):
        # Examen o licencia paga: no hay horas en el local; se paga la jornada.
        row.novelty = choice
        row.novelty_minutes = 0
        for field in SLOT_FIELDS:
            setattr(row, field, None)
    elif choice == "Vacaciones":
        row.novelty = "Vacaciones"
        row.novelty_minutes = 0
        for field in SLOT_FIELDS:
            setattr(row, field, (expected.get(field) or None) if field in slots else None)
    else:  # Inasistencia / Delivery: no hay horas en el local.
        row.novelty = choice
        row.novelty_minutes = 0
        for field in SLOT_FIELDS:
            setattr(row, field, None)

    after = tuple(getattr(row, f, None) for f in SLOT_FIELDS) + (
        getattr(row, "novelty", None),
        int(getattr(row, "novelty_minutes", 0) or 0),
    )
    return before != after


def current_choice(row, has_payload: bool) -> str:
    """Valor que muestra el selector de la planilla para un día ya cargado."""
    if row is None or not has_payload:
        return "OK"
    novelty = (getattr(row, "novelty", None) or "").strip()
    if not novelty:
        return "OK"
    if novelty in QUICK_NOVELTIES:
        return novelty
    return "KEEP"  # Novedad con minutos u otra: se edita en el detalle.


def can_mark(last_mark_at: Optional[datetime], now: datetime) -> bool:
    if last_mark_at is None:
        return True
    return (now - last_mark_at) >= timedelta(minutes=MIN_MINUTES_BETWEEN_MARKS)
