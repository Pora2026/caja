"""Carga rápida de asistencia: semana en una pantalla y marcas desde el celular.

La lógica de horas pagables sigue en AttendanceCoreService. Este módulo sólo
decide qué escribir en Attendance según la elección rápida del administrador
o la marca del colaborador.
"""
from __future__ import annotations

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
    ("Delivery", "Delivery"),
)
QUICK_VALUES = {value for value, _label in QUICK_CHOICES}
QUICK_NOVELTIES = QUICK_VALUES - {"OK"}

# Minutos mínimos entre dos marcas, para evitar el doble toque.
MIN_MINUTES_BETWEEN_MARKS = 3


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
    return next_slot(slots, done_set)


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
