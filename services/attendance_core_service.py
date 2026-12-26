from __future__ import annotations

import re
import unicodedata
from datetime import date, timedelta
from typing import Optional, Tuple


class AttendanceCoreService:
    # Reglas de liquidación vigentes desde la quincena que se paga el 02/01/2027.
    # Los días anteriores conservan el cálculo histórico.
    RULES_V2_FROM = date(2026, 12, 21)
    # Se planifica 07:55 para estar trabajando a las 08:00: hasta 5 min no es tardanza.
    ENTRY_GRACE_MIN = 5
    # Feriados en que se trabaja medio turno (como un sábado).
    HALF_SHIFT_HOLIDAYS = ("LABORABLE", "MEDIO_DIA")
    EXAM_LIMIT_PER_MONTH = 1
    # Se puede trabajar hasta 10 min menos que la jornada sin justificar: esos minutos no se pagan.
    SHORTFALL_OK_MIN = 10

    def uses_rules_v2(self, d) -> bool:
        return isinstance(d, date) and d >= self.RULES_V2_FROM

    def shortfall_ok_min(self, d) -> int:
        return int(self.SHORTFALL_OK_MIN) if self.uses_rules_v2(d) else 0

    def is_half_shift_holiday_type(self, htype) -> bool:
        return (htype or "").upper().strip() in self.HALF_SHIFT_HOLIDAYS

    def _effective_in(self, actual_in: str, expected_in: str, d) -> str:
        """Desde v2, llegar antes de la hora planificada no suma horas."""
        if not self.uses_rules_v2(d):
            return actual_in
        real = self.time_to_min(actual_in or "")
        expected = self.time_to_min(expected_in or "")
        if real is None or expected is None or real >= expected:
            return actual_in
        return expected_in

    def __init__(
        self,
        *,
        db,
        Attendance,
        AttendanceConsumption,
        RotationConfig,
        Vacation,
        CalendarDay,
        employees,
        group_a,
        group_b,
        jornada_min,
        saturday_min,
        rp_limit_min_per_month,
        sick_limit_min_per_month,
        max_consumos,
        novelty_items,
        User=None,
        WeeklySchedule=None,
        rp_limit_min_per_event=120,
    ):
        self.db = db
        self.Attendance = Attendance
        self.AttendanceConsumption = AttendanceConsumption
        self.RotationConfig = RotationConfig
        self.Vacation = Vacation
        self.CalendarDay = CalendarDay
        self.EMPLOYEES = employees
        self.GROUP_A = group_a
        self.GROUP_B = group_b
        self.JORNADA_MIN = jornada_min
        self.SATURDAY_MIN = saturday_min
        self.RP_LIMIT_MIN_PER_MONTH = rp_limit_min_per_month
        self.RP_LIMIT_MIN_PER_EVENT = rp_limit_min_per_event
        self.SICK_LIMIT_MIN_PER_MONTH = sick_limit_min_per_month
        self.MAX_CONSUMOS = max_consumos
        self.NOVELTY_ITEMS = novelty_items
        self.User = User
        self.WeeklySchedule = WeeklySchedule

    def _require_user_model(self):
        if self.User is None:
            raise RuntimeError("User model no configurado en AttendanceCoreService.")

    def normalize_collaborator_name(self, value: str) -> str:
        name = " ".join((value or "").strip().split())
        if not name:
            raise ValueError("El nombre no puede quedar vacío.")
        if len(name) > 50:
            raise ValueError("El nombre no puede superar los 50 caracteres.")
        return name

    def collaborators(self, include_inactive: bool = True):
        """Usuarios con rol colaborador. User.id es la identidad estable."""
        if self.User is None:
            return []
        q = self.User.query.filter_by(role="user")
        if not include_inactive:
            q = q.filter_by(is_active=1)
        return q.order_by(self.User.id.asc()).all()

    def active_employee_names(self) -> list[str]:
        if self.User is None:
            return list(self.EMPLOYEES)
        return [
            (u.username or "").strip()
            for u in self.collaborators(include_inactive=False)
            if (u.username or "").strip()
        ]

    def employee_filter_names(self) -> list[str]:
        """
        Activos + nombres que existan en el histórico.
        Así un colaborador eliminado sigue pudiendo consultarse.
        """
        names = []
        seen = set()

        for name in self.active_employee_names():
            key = name.casefold()
            if key not in seen:
                seen.add(key)
                names.append(name)

        try:
            historical = (
                self.Attendance.query
                .with_entities(self.Attendance.employee)
                .distinct()
                .order_by(self.Attendance.employee.asc())
                .all()
            )
            for row in historical:
                name = (row[0] or "").strip()
                key = name.casefold()
                if name and key not in seen:
                    seen.add(key)
                    names.append(name)
        except Exception:
            pass

        return names

    def _find_collaborator(self, user_id: int):
        self._require_user_model()
        u = self.db.session.get(self.User, int(user_id))
        if not u or u.role != "user":
            raise ValueError("Colaborador inválido.")
        return u

    def add_collaborator(self, name: str):
        self._require_user_model()
        name = self.normalize_collaborator_name(name)

        for u in self.User.query.order_by(self.User.id.asc()).all():
            if (u.username or "").strip().casefold() == name.casefold():
                if u.role == "user" and not int(u.is_active or 0):
                    raise ValueError(
                        "Ese colaborador ya existe como eliminado. "
                        "Use Restaurar para conservar su identidad e historial."
                    )
                raise ValueError("Ya existe un usuario con ese nombre.")

        u = self.User(username=name, role="user", is_active=1)
        self.db.session.add(u)
        self.db.session.flush()
        return u

    def rename_collaborator(self, user_id: int, new_name: str):
        """
        Renombra sin cambiar User.id.

        Attendance y Vacation conservan texto legacy; se sincroniza ese espejo
        para que historial y filtros no se fragmenten por el cambio de nombre.
        AdvanceRequest ya usa user_id y no necesita migración.
        """
        u = self._find_collaborator(user_id)
        old_name = (u.username or "").strip()
        new_name = self.normalize_collaborator_name(new_name)

        if old_name == new_name:
            return u

        for other in self.User.query.order_by(self.User.id.asc()).all():
            if other.id != u.id and (other.username or "").strip().casefold() == new_name.casefold():
                raise ValueError("Ya existe un usuario con ese nombre.")

        # Evita colisiones del UNIQUE(day, employee) con históricos huérfanos.
        clash = self.Attendance.query.filter_by(employee=new_name).first()
        if clash is not None:
            raise ValueError(
                "Ya existen asistencias históricas con ese nombre. "
                "Elija otro para no mezclar identidades."
            )

        self.Attendance.query.filter_by(employee=old_name).update(
            {"employee": new_name},
            synchronize_session=False,
        )
        self.Vacation.query.filter_by(employee=old_name).update(
            {"employee": new_name},
            synchronize_session=False,
        )

        # Compatibilidad temporal con la rotación A/B hasta reemplazarla
        # por la precarga semanal de horarios.
        try:
            configs = self.RotationConfig.query.order_by(self.RotationConfig.id.asc()).all()
            for cfg in configs:
                mapping = self.parse_week0_map(cfg.week0_map)
                if old_name in mapping:
                    rebuilt = []
                    for emp, group in mapping.items():
                        rebuilt.append(
                            f"{new_name if emp == old_name else emp}:{group}"
                        )
                    cfg.week0_map = ",".join(rebuilt)
        except Exception:
            pass

        u.username = new_name
        self.db.session.flush()
        return u

    def deactivate_collaborator(self, user_id: int):
        """Baja lógica: desaparece de operación diaria, conserva historial."""
        u = self._find_collaborator(user_id)
        u.is_active = 0
        self.db.session.flush()
        return u

    def reactivate_collaborator(self, user_id: int):
        u = self._find_collaborator(user_id)
        u.is_active = 1
        self.db.session.flush()
        return u

    def valid_time_str(self, t: str) -> bool:
        if not t:
            return True
        if len(t) != 5 or t[2] != ":":
            return False
        hh, mm = t.split(":")
        if not (hh.isdigit() and mm.isdigit()):
            return False
        h = int(hh)
        m = int(mm)
        return 0 <= h <= 23 and 0 <= m <= 59

    def time_to_min(self, t: str) -> Optional[int]:
        if not t or not self.valid_time_str(t):
            return None
        hh, mm = map(int, t.split(":"))
        return hh * 60 + mm

    def diff_minutes(self, t_in: str, t_out: str):
        mi = self.time_to_min(t_in)
        mo = self.time_to_min(t_out)
        if mi is None or mo is None:
            return None
        return mo - mi

    def segment_tardy_minutes(self, actual_in: str, expected_in: str) -> int:
        """Minutos de tardanza de una franja. Nunca devuelve valores negativos.

        Se cuenta desde la hora planificada + 5 min (07:55 -> tarde desde 08:01).
        """
        real = self.time_to_min(actual_in or "")
        expected = self.time_to_min(expected_in or "")
        if real is None or expected is None:
            return 0
        return max(0, real - (expected + self.ENTRY_GRACE_MIN))

    def segment_early_exit_minutes(self, actual_out: str, expected_out: str) -> int:
        """Minutos de salida anticipada de una franja."""
        real = self.time_to_min(actual_out or "")
        expected = self.time_to_min(expected_out or "")
        if real is None or expected is None:
            return 0
        return max(0, expected - real)

    def turn_layout(self, expected: dict) -> str:
        """
        Devuelve el layout explícito cuando existe.
        Si no, lo infiere a partir de las franjas horarias.
        """
        explicit = ((expected or {}).get("layout") or "").strip().upper()
        if explicit in ("CORTADO", "CORRIDO", "OFF"):
            return explicit

        has_morning = bool(
            (expected or {}).get("morning_in")
            or (expected or {}).get("morning_out")
        )
        has_afternoon = bool(
            (expected or {}).get("afternoon_in")
            or (expected or {}).get("afternoon_out")
        )
        if has_morning and has_afternoon:
            return "CORTADO"
        if has_morning or has_afternoon:
            return "CORRIDO"
        return "SIN_TURNO"

    def fmt_minutes(self, m):
        if m is None:
            return "-"
        sign = "-" if m < 0 else ""
        m = abs(int(m))
        return f"{sign}{m//60:02d}:{m%60:02d}"

    def emp_key(self, name: str) -> str:
        normalized = unicodedata.normalize("NFKD", (name or "").strip())
        ascii_name = "".join(ch for ch in normalized if not unicodedata.combining(ch))
        safe = re.sub(r"[^a-zA-Z0-9]+", "_", ascii_name).strip("_").lower()
        return safe or "empleado"

    def _parse_amount_to_int(self, s: str) -> int:
        s = (s or '').strip()
        s = s.replace('.', '').replace(',', '')
        digits = re.findall(r'\d+', s)
        return int(''.join(digits)) if digits else 0

    def extract_consumptions_from_notes(self, notes: str, max_items: int | None = None):
        if max_items is None:
            max_items = self.MAX_CONSUMOS
        if not notes:
            return []
        txt = str(notes).strip()
        if '$' not in txt:
            return []
        parts = re.split(r'[\/\|,]+', txt)
        out = []
        for p in parts:
            p = p.strip()
            if '$' not in p:
                continue
            m = re.search(r'(?P<item>.*?)(\$)\s*(?P<amt>[\d\.\,]+)', p)
            if not m:
                continue
            item = (m.group('item') or '').strip() or 'Consumo'
            amt = self._parse_amount_to_int(m.group('amt'))
            if amt <= 0:
                continue
            out.append((item[:120], amt))
            if len(out) >= max_items:
                break
        return out

    def extract_consumptions_and_clean_notes(self, notes: str, max_items: int | None = None):
        if max_items is None:
            max_items = self.MAX_CONSUMOS
        if notes is None:
            return [], None
        txt = str(notes).strip()
        if txt == '':
            return [], None
        cons = self.extract_consumptions_from_notes(txt, max_items=max_items)
        if not cons:
            return [], txt
        cleaned_parts = []
        parts = re.split(r'[\/\|,]+', txt)
        for p in parts:
            p = p.strip()
            if '$' in p:
                p2 = re.sub(r'\$\s*[\d\.\,]+', '', p).strip()
                if p2:
                    cleaned_parts.append(p2)
            else:
                if p:
                    cleaned_parts.append(p)
        notes_clean = ' / '.join(cleaned_parts).strip()
        return cons, (notes_clean if notes_clean else None)

    def week_monday(self, d: date) -> date:
        return d - timedelta(days=d.weekday())

    def _user_for_employee_name(self, emp: str):
        if self.User is None:
            return None
        return self.User.query.filter_by(username=emp).first()

    def _schedule_dict(self, row) -> dict:
        if row is None:
            return {}
        return {
            "layout": (row.layout or "CORTADO").upper(),
            "morning_in": row.morning_in or "",
            "morning_out": row.morning_out or "",
            "afternoon_in": row.afternoon_in or "",
            "afternoon_out": row.afternoon_out or "",
        }

    def weekly_schedule_for_user_day(self, user_id: int, d: date):
        if self.WeeklySchedule is None:
            return None
        return self.WeeklySchedule.query.filter_by(
            employee_id=int(user_id),
            day=d,
        ).first()

    def weekly_schedule_for_employee_day(self, emp: str, d: date):
        u = self._user_for_employee_name(emp)
        if not u:
            return None
        return self.weekly_schedule_for_user_day(u.id, d)

    def expected_times_for_employee(self, emp: str, d: date, attendance=None) -> dict:
        """
        La planificación semanal es la fuente principal.
        En feriado laborable, el día se trata como un sábado especial:
        Mañana / Tarde / OFF, con override propio por fecha.
        Si no existe, conserva la lógica A/B histórica como fallback.
        """
        if self.is_half_shift_holiday_type(self.get_holiday_type(d)):
            return self.laborable_holiday_expected_for_employee(
                emp,
                d,
                attendance,
            )

        schedule = self.weekly_schedule_for_employee_day(emp, d)
        if schedule is not None:
            return self._schedule_dict(schedule)

        g = None
        if attendance is not None:
            g = getattr(attendance, "group_code", None)
        if g not in ("A", "B"):
            g = self.group_for_employee_on_day(emp, d)

        out = dict(self.expected_times_for_group(g, d))
        out["layout"] = self.turn_layout(out)
        return out

    def planned_minutes_from_expected(self, expected: dict) -> int:
        total = 0
        for start_key, end_key in (
            ("morning_in", "morning_out"),
            ("afternoon_in", "afternoon_out"),
        ):
            start = (expected or {}).get(start_key) or ""
            end = (expected or {}).get(end_key) or ""
            diff = self.diff_minutes(start, end) if start and end else None
            if diff is not None and diff > 0:
                total += diff
        return total

    def planned_minutes_for_employee_day(
        self,
        emp: str,
        d: date,
        attendance=None,
        expected: Optional[dict] = None,
    ) -> int:
        exp = expected or self.expected_times_for_employee(emp, d, attendance)
        if self.turn_layout(exp) == "OFF":
            return 0
        planned = self.planned_minutes_from_expected(exp)
        return planned if planned > 0 else self.jornada_min_for_day(d)

    def corrido_compensation_minutes(self, d: date, expected: dict) -> int:
        """
        Regla de liquidación:
        un CORRIDO de lunes a viernes que suma 09:05 reales se computa 09:10.
        No altera las horas reales y no se aplica a otras duraciones.
        """
        if d.weekday() >= 5:
            return 0
        # Desde v2 el corrido planificado es 07:55-17:05 (9:10): no hay compensación.
        if self.uses_rules_v2(d):
            return 0

        layout = (
            (expected or {}).get("layout")
            or self.turn_layout(expected or {})
        ).upper()
        if layout != "CORRIDO":
            return 0

        planned = self.planned_minutes_from_expected(expected or {})
        return 5 if planned == 545 else 0

    def validate_schedule_times(
        self,
        layout: str,
        morning_in: str,
        morning_out: str,
        afternoon_in: str = "",
        afternoon_out: str = "",
    ) -> dict:
        layout = (layout or "").strip().upper()
        if layout not in ("CORTADO", "CORRIDO"):
            raise ValueError("Tipo de turno inválido.")

        mi = (morning_in or "").strip()
        mo = (morning_out or "").strip()
        ai = (afternoon_in or "").strip()
        ao = (afternoon_out or "").strip()

        values = [mi, mo] if layout == "CORRIDO" else [mi, mo, ai, ao]
        if any(not value for value in values):
            raise ValueError("Complete todas las horas requeridas.")

        for value in values:
            if not self.valid_time_str(value):
                raise ValueError(f"Hora inválida: {value}")

        first = self.diff_minutes(mi, mo)
        if first is None or first <= 0:
            raise ValueError("La salida debe ser posterior a la entrada.")

        if layout == "CORRIDO":
            ai = ""
            ao = ""
        else:
            second = self.diff_minutes(ai, ao)
            if second is None or second <= 0:
                raise ValueError("La salida de la tarde debe ser posterior a la entrada.")
            if self.time_to_min(ai) < self.time_to_min(mo):
                raise ValueError("La entrada de la tarde no puede ser anterior a la salida de la mañana.")

        return {
            "layout": layout,
            "morning_in": mi,
            "morning_out": mo,
            "afternoon_in": ai,
            "afternoon_out": ao,
        }

    def upsert_weekly_schedule(
        self,
        user_id: int,
        d: date,
        layout: str,
        morning_in: str,
        morning_out: str,
        afternoon_in: str = "",
        afternoon_out: str = "",
    ):
        if self.WeeklySchedule is None:
            raise RuntimeError("WeeklySchedule model no configurado.")

        data = self.validate_schedule_times(
            layout,
            morning_in,
            morning_out,
            afternoon_in,
            afternoon_out,
        )

        row = self.weekly_schedule_for_user_day(user_id, d)
        if row is None:
            row = self.WeeklySchedule(
                employee_id=int(user_id),
                day=d,
            )
            self.db.session.add(row)

        row.layout = data["layout"]
        row.morning_in = data["morning_in"] or None
        row.morning_out = data["morning_out"] or None
        row.afternoon_in = data["afternoon_in"] or None
        row.afternoon_out = data["afternoon_out"] or None
        self.db.session.flush()
        return row

    def _schedule_signature(self, data: dict) -> tuple:
        return (
            (data.get("layout") or "CORTADO").upper(),
            data.get("morning_in") or "",
            data.get("morning_out") or "",
            data.get("afternoon_in") or "",
            data.get("afternoon_out") or "",
        )

    def _most_common_weekday_schedule(self, user_id: int, monday: date):
        """Devuelve el patrón más repetido de lunes a viernes guardado."""
        found = []
        for offset in range(5):
            row = self.weekly_schedule_for_user_day(
                user_id,
                monday + timedelta(days=offset),
            )
            if row is not None:
                found.append(self._schedule_dict(row))

        if not found:
            return None

        counts = {}
        first_by_signature = {}
        for data in found:
            signature = self._schedule_signature(data)
            counts[signature] = counts.get(signature, 0) + 1
            first_by_signature.setdefault(signature, data)

        winner = max(counts, key=counts.get)
        return dict(first_by_signature[winner])

    def weekly_weekday_draft(self, user, monday: date) -> dict:
        """
        Patrón base lunes-viernes.
        Si la semana actual tiene diferencias, toma el horario más repetido;
        las excepciones diarias quedan fuera de esta pantalla.
        """
        current = self._most_common_weekday_schedule(user.id, monday)
        if current is not None:
            current["source"] = "GUARDADO"
            return current

        previous = self._most_common_weekday_schedule(
            user.id,
            monday - timedelta(days=7),
        )
        if previous is not None:
            previous["source"] = "SEMANA_ANTERIOR"
            return previous

        emp = (user.username or "").strip()
        exp = dict(
            self.expected_times_for_group(
                self.group_for_employee_on_day(emp, monday),
                monday,
            )
        )
        exp["layout"] = self.turn_layout(exp)
        exp["source"] = "HISTORICO"
        return exp

    def saturday_shift_from_expected(self, expected: dict) -> str:
        if self.turn_layout(expected or {}) == "OFF":
            return "OFF"
        if (expected or {}).get("afternoon_in") or (expected or {}).get("afternoon_out"):
            return "AFTERNOON"
        return "MORNING"

    def saturday_expected_for_shift(self, shift: str) -> dict:
        shift = (shift or "").strip().upper()
        if shift == "OFF":
            return {
                "layout": "OFF",
                "morning_in": "",
                "morning_out": "",
                "afternoon_in": "",
                "afternoon_out": "",
            }
        if shift == "AFTERNOON":
            return {
                "layout": "CORRIDO",
                "morning_in": "",
                "morning_out": "",
                "afternoon_in": "15:55",
                "afternoon_out": "21:00",
            }
        return {
            "layout": "CORRIDO",
            "morning_in": "07:55",
            "morning_out": "13:00",
            "afternoon_in": "",
            "afternoon_out": "",
        }


    def laborable_holiday_shift_for_employee(
        self,
        emp: str,
        d: date,
        attendance=None,
    ) -> str:
        """
        Feriado laborable: se comporta como un sábado especial.

        Si ya existe un override diario explícito con formato de medio turno
        (Mañana/Tarde/OFF), se respeta. Un horario semanal normal de ese día
        no se toma como turno de feriado.
        """
        schedule = self.weekly_schedule_for_employee_day(emp, d)
        if schedule is not None:
            current = self._schedule_dict(schedule)
            current_sig = self._schedule_signature(current)
            for shift in ("OFF", "MORNING", "AFTERNOON"):
                candidate = self.saturday_expected_for_shift(shift)
                if current_sig == self._schedule_signature(candidate):
                    return shift

        g = None
        if attendance is not None:
            g = getattr(attendance, "group_code", None)
        if g not in ("A", "B"):
            g = self.group_for_employee_on_day(emp, d)

        return "MORNING" if g == "A" else "AFTERNOON"

    def laborable_holiday_expected_for_employee(
        self,
        emp: str,
        d: date,
        attendance=None,
    ) -> dict:
        shift = self.laborable_holiday_shift_for_employee(
            emp,
            d,
            attendance,
        )
        out = self.saturday_expected_for_shift(shift)
        out["holiday_shift"] = shift
        return out

    def upsert_laborable_holiday_schedule(
        self,
        user_id: int,
        d: date,
        shift: str,
    ):
        """Guarda la excepción diaria Mañana/Tarde/OFF de un feriado laborable."""
        shift = (shift or "").strip().upper()
        if shift not in ("OFF", "MORNING", "AFTERNOON"):
            raise ValueError("Turno de feriado inválido.")
        return self.upsert_saturday_schedule(user_id, d, shift)

    def upsert_laborable_holiday_schedule_for_employee(
        self,
        emp: str,
        d: date,
        shift: str,
    ):
        """Versión por nombre para que la ruta no dependa del modelo User."""
        user = self._user_for_employee_name(emp)
        if user is None:
            raise ValueError(f"No se encontró el colaborador {emp}.")
        return self.upsert_laborable_holiday_schedule(user.id, d, shift)

    def weekly_saturday_draft(self, user, saturday: date) -> dict:
        current = self.weekly_schedule_for_user_day(user.id, saturday)
        if current is not None:
            data = self._schedule_dict(current)
            if self.turn_layout(data) == "OFF":
                out = self.saturday_expected_for_shift("OFF")
                out["source"] = "GUARDADO"
                out["shift"] = "OFF"
                return out
            if data.get("morning_in") or data.get("afternoon_in"):
                shift = self.saturday_shift_from_expected(data)
                out = self.saturday_expected_for_shift(shift)
                out["source"] = "GUARDADO"
                out["shift"] = shift
                return out

        previous = self.weekly_schedule_for_user_day(
            user.id,
            saturday - timedelta(days=7),
        )
        if previous is not None:
            data = self._schedule_dict(previous)
            if self.turn_layout(data) == "OFF":
                out = self.saturday_expected_for_shift("OFF")
                out["source"] = "SEMANA_ANTERIOR"
                out["shift"] = "OFF"
                return out
            if data.get("morning_in") or data.get("afternoon_in"):
                shift = self.saturday_shift_from_expected(data)
                out = self.saturday_expected_for_shift(shift)
                out["source"] = "SEMANA_ANTERIOR"
                out["shift"] = shift
                return out

        emp = (user.username or "").strip()
        exp = self.expected_times_for_group(
            self.group_for_employee_on_day(emp, saturday),
            saturday,
        )
        shift = self.saturday_shift_from_expected(exp)
        out = self.saturday_expected_for_shift(shift)
        out["source"] = "HISTORICO"
        out["shift"] = shift
        return out

    def upsert_saturday_schedule(self, user_id: int, saturday: date, shift: str):
        """Sábado: Mañana 07:55-13:00 o Tarde 15:55-21:00."""
        if self.WeeklySchedule is None:
            raise RuntimeError("WeeklySchedule model no configurado.")

        data = self.saturday_expected_for_shift(shift)
        row = self.weekly_schedule_for_user_day(user_id, saturday)
        if row is None:
            row = self.WeeklySchedule(
                employee_id=int(user_id),
                day=saturday,
            )
            self.db.session.add(row)

        row.layout = data["layout"]
        row.morning_in = data["morning_in"] or None
        row.morning_out = data["morning_out"] or None
        row.afternoon_in = data["afternoon_in"] or None
        row.afternoon_out = data["afternoon_out"] or None
        self.db.session.flush()
        return row

    def save_week_pattern(
        self,
        user_id: int,
        monday: date,
        weekday_layout: str,
        morning_in: str,
        morning_out: str,
        afternoon_in: str,
        afternoon_out: str,
        saturday_shift: str,
    ) -> int:
        """
        La UI carga una sola regla L-V; internamente se persiste en cada día.
        Esto deja abierta la posibilidad de overrides diarios.
        """
        weekday = self.validate_schedule_times(
            weekday_layout,
            morning_in,
            morning_out,
            afternoon_in,
            afternoon_out,
        )

        count = 0
        for offset in range(5):
            d = monday + timedelta(days=offset)
            self.upsert_weekly_schedule(
                user_id,
                d,
                weekday["layout"],
                weekday["morning_in"],
                weekday["morning_out"],
                weekday["afternoon_in"],
                weekday["afternoon_out"],
            )
            count += 1

        self.upsert_saturday_schedule(
            user_id,
            monday + timedelta(days=5),
            saturday_shift,
        )
        return count + 1

    def weekly_schedule_draft(self, user, d: date) -> dict:
        """
        Prioridad:
        1) horario ya guardado para ese día;
        2) mismo día de la semana anterior;
        3) horario histórico A/B como primer punto de partida.
        """
        current = self.weekly_schedule_for_user_day(user.id, d)
        if current is not None:
            data = self._schedule_dict(current)
            data["source"] = "GUARDADO"
            return data

        if d.weekday() == 5:
            # Sábado sin cargar: siempre medio día (mañana o tarde).
            out = dict(self.weekly_saturday_draft(user, d))
            out.pop("shift", None)
            return out

        previous = self.weekly_schedule_for_user_day(
            user.id,
            d - timedelta(days=7),
        )
        if previous is not None:
            data = self._schedule_dict(previous)
            data["source"] = "SEMANA_ANTERIOR"
            return data

        emp = (user.username or "").strip()
        exp = self.expected_times_for_group(
            self.group_for_employee_on_day(emp, d),
            d,
        )
        data = dict(exp)
        data["layout"] = self.turn_layout(exp)
        data["source"] = "HISTORICO"
        return data

    def copy_previous_week(self, target_monday: date, users) -> int:
        """Mantiene para la nueva semana el patrón base de la semana anterior."""
        count = 0
        previous_monday = target_monday - timedelta(days=7)

        for user in users:
            weekday = self.weekly_weekday_draft(user, previous_monday)
            saturday = self.weekly_saturday_draft(
                user,
                previous_monday + timedelta(days=5),
            )
            count += self.save_week_pattern(
                user.id,
                target_monday,
                weekday["layout"],
                weekday["morning_in"],
                weekday["morning_out"],
                weekday.get("afternoon_in") or "",
                weekday.get("afternoon_out") or "",
                saturday["shift"],
            )

        return count

    def rotation_config_get(self):
        return self.RotationConfig.query.order_by(self.RotationConfig.id.desc()).first()

    def parse_week0_map(self, s: str) -> dict:
        m = {}
        if not s:
            return m
        parts = [p.strip() for p in s.split(',') if p.strip()]
        for p in parts:
            if ':' in p:
                emp, g = p.split(':', 1)
                emp = emp.strip()
                g = g.strip().upper()
                if emp and g in ('A', 'B'):
                    m[emp] = g
        return m

    def make_week0_map_str(self, m: dict) -> str:
        out = []
        for emp in self.EMPLOYEES:
            g = (m.get(emp) or 'A').upper()
            if g not in ('A', 'B'):
                g = 'A'
            out.append(f'{emp}:{g}')
        return ','.join(out)

    def group_for_employee_on_day(self, emp: str, d: date) -> str:
        cfg = self.rotation_config_get()
        if not cfg or not cfg.week0_map:
            return 'A'
        week0 = self.parse_week0_map(cfg.week0_map)
        base = week0.get(emp, 'A')
        base = base if base in ('A', 'B') else 'A'
        monday = self.week_monday(d)
        monday0 = self.week_monday(cfg.created_at.date())
        weeks = (monday - monday0).days // 7
        if weeks % 2 == 0:
            return base
        return 'B' if base == 'A' else 'A'

    def expected_times_for_group(self, g: str, d: Optional[date] = None):
        if d is not None and d.weekday() == 5:
            if g == 'A':
                return {
                    'morning_in': '07:55',
                    'morning_out': '13:00',
                    'afternoon_in': '',
                    'afternoon_out': '',
                }
            return {
                'morning_in': '',
                'morning_out': '',
                'afternoon_in': '15:55',
                'afternoon_out': '21:00',
            }
        return self.GROUP_A if g == 'A' else self.GROUP_B

    def is_vacation(self, emp: str, d: date) -> bool:
        v = self.Vacation.query.filter(
            self.Vacation.employee == emp,
            self.Vacation.start_day <= d,
            self.Vacation.end_day >= d
        ).first()
        return bool(v)

    def month_range(self, d: date) -> Tuple[date, date]:
        start = d.replace(day=1)
        if start.month == 12:
            end = date(start.year + 1, 1, 1) - timedelta(days=1)
        else:
            end = date(start.year, start.month + 1, 1) - timedelta(days=1)
        return start, end

    def jornada_min_for_day(self, d: date) -> int:
        if d.weekday() == 5:
            return self.SATURDAY_MIN
        if self.is_half_shift_holiday_type(self.get_holiday_type(d)):
            return self.SATURDAY_MIN
        return self.JORNADA_MIN

    def get_holiday_type(self, d: date) -> str:
        row = self.CalendarDay.query.filter_by(day=d).first()
        return (row.holiday_type or '') if row else ''

    def set_holiday_type(self, d: date, htype: str):
        row = self.CalendarDay.query.filter_by(day=d).first()
        if not row:
            row = self.CalendarDay(day=d, holiday_type=htype or '')
            self.db.session.add(row)
        else:
            row.holiday_type = htype or ''

    def monthly_used_minutes(self, emp: str, d: date, novelty_name: str) -> int:
        start, end = self.month_range(d)
        q = self.Attendance.query.filter(
            self.Attendance.employee == emp,
            self.Attendance.day >= start,
            self.Attendance.day <= end,
            self.Attendance.novelty == novelty_name
        ).all()
        return sum(int(a.novelty_minutes or 0) for a in q)

    def novelty_balance(self, emp: str, d: date, novelty_name: str, *, exclude_attendance_id=None) -> dict:
        start, end = self.month_range(d)
        q = self.Attendance.query.filter(
            self.Attendance.employee == emp,
            self.Attendance.day >= start,
            self.Attendance.day <= end,
            self.Attendance.novelty == novelty_name,
        )
        if exclude_attendance_id:
            q = q.filter(self.Attendance.id != int(exclude_attendance_id))
        used = sum(int(row.novelty_minutes or 0) for row in q.all())
        if novelty_name == "Razones particulares":
            limit = int(self.RP_LIMIT_MIN_PER_MONTH)
        elif novelty_name == "Enfermedad":
            limit = int(self.SICK_LIMIT_MIN_PER_MONTH)
        else:
            limit = 0
        return {
            "used_min": max(0, used),
            "limit_min": max(0, limit),
            "remaining_min": max(0, limit - used),
        }

    def validate_novelty_minutes(self, emp: str, d: date, novelty_name: str, requested_minutes: int, *, attendance_id=None) -> int:
        requested = max(0, int(requested_minutes or 0))

        if novelty_name == "Razones particulares":
            if requested <= 0:
                raise ValueError("Ingrese los minutos de Razones particulares.")

            balance = self.novelty_balance(
                emp, d, novelty_name, exclude_attendance_id=attendance_id
            )
            allowed_now = min(
                int(self.RP_LIMIT_MIN_PER_EVENT),
                int(balance["remaining_min"]),
            )
            if requested > allowed_now:
                excess = requested - allowed_now
                raise ValueError(
                    "No se puede guardar esa Razón Particular. "
                    f"Podés cargar como RP hasta {self.fmt_minutes(allowed_now)}. "
                    f"Excedente: {self.fmt_minutes(excess)}. "
                    "Cargá ese excedente manualmente como Tardanza o Retiro anticipado en Asistencia. "
                    f"Cupo mensual restante: {self.fmt_minutes(balance['remaining_min'])} "
                    f"de {self.fmt_minutes(balance['limit_min'])}; "
                    f"máximo por evento: {self.fmt_minutes(self.RP_LIMIT_MIN_PER_EVENT)}."
                )

        elif novelty_name == "Enfermedad":
            if requested <= 0:
                raise ValueError("Ingrese las horas de enfermedad.")
            balance = self.novelty_balance(
                emp, d, novelty_name, exclude_attendance_id=attendance_id
            )
            if requested > balance["remaining_min"]:
                raise ValueError(
                    "No se puede guardar Enfermedad. "
                    f"Cupo mensual disponible: {self.fmt_minutes(balance['remaining_min'])} "
                    f"de {self.fmt_minutes(balance['limit_min'])}."
                )

        return requested

    def validate_exam(self, emp: str, d: date, *, attendance_id=None) -> None:
        """Licencia por examen: hasta EXAM_LIMIT_PER_MONTH días por mes."""
        start, end = self.month_range(d)
        q = self.Attendance.query.filter(
            self.Attendance.employee == emp,
            self.Attendance.day >= start,
            self.Attendance.day <= end,
            self.Attendance.novelty == "Examen",
        )
        if attendance_id:
            q = q.filter(self.Attendance.id != int(attendance_id))
        if q.count() >= self.EXAM_LIMIT_PER_MONTH:
            raise ValueError(
                f"{emp} ya usó la licencia por examen de este mes "
                f"(máximo {self.EXAM_LIMIT_PER_MONTH})."
            )

    def day_tardy_minutes(self, a, expected: dict) -> int:
        """Suma de tardanzas de todos los ingresos planificados del día."""
        layout = self.turn_layout(expected or {})
        total = 0
        pairs = []
        if layout == "CORTADO":
            pairs = [("morning_in", "morning_in"), ("afternoon_in", "afternoon_in")]
        elif (expected or {}).get("morning_in"):
            pairs = [("morning_in", "morning_in")]
        elif (expected or {}).get("afternoon_in"):
            pairs = [("afternoon_in", "afternoon_in")]
        for real_field, exp_field in pairs:
            total += self.segment_tardy_minutes(
                getattr(a, real_field, None) or "",
                (expected or {}).get(exp_field) or "",
            )
        return total

    def compute_work_minutes_and_flags(self, a) -> dict:
        emp = a.employee
        d = a.day
        warnings = []
        g = a.group_code or self.group_for_employee_on_day(emp, d)
        exp = self.expected_times_for_employee(emp, d, a)
        planned_work_min = self.planned_minutes_for_employee_day(
            emp,
            d,
            a,
            expected=exp,
        )

        layout = (exp.get('layout') or self.turn_layout(exp)).upper()
        hday = (self.get_holiday_type(d) or '').upper().strip()
        compensation_min = (
            0
            if self.is_half_shift_holiday_type(hday)
            else self.corrido_compensation_minutes(d, exp)
        )
        jornada_min = planned_work_min + compensation_min
        use_morning = bool(
            exp.get('morning_in') or exp.get('morning_out')
        )
        use_afternoon = bool(
            exp.get('afternoon_in') or exp.get('afternoon_out')
        )

        if layout == 'CORRIDO':
            if use_morning:
                use_afternoon = False
            elif use_afternoon:
                use_morning = False

        has_active_actual = bool(
            (use_morning and (a.morning_in or a.morning_out))
            or
            (use_afternoon and (a.afternoon_in or a.afternoon_out))
        )

        if a.novelty == 'Vacaciones' or self.is_vacation(emp, d):
            return {'total_worked_min': planned_work_min, 'payable_min': jornada_min, 'tardy_min': 0, 'rp_unpaid_min': 0, 'sick_unpaid_min': 0, 'compensation_min': compensation_min, 'warnings': ['Vacaciones'], 'group': g, 'exp': exp}
        if a.novelty == 'Inasistencia':
            return {'total_worked_min': 0, 'payable_min': 0, 'tardy_min': 0, 'rp_unpaid_min': 0, 'sick_unpaid_min': 0, 'compensation_min': 0, 'warnings': ['Inasistencia'], 'group': g, 'exp': exp}
        if a.novelty == 'Delivery':
            return {'total_worked_min': 0, 'payable_min': 0, 'tardy_min': 0, 'rp_unpaid_min': 0, 'sick_unpaid_min': 0, 'compensation_min': 0, 'warnings': ['Delivery (pago aparte)'], 'group': g, 'exp': exp}
        if a.novelty in ('Examen', 'Licencia paga'):
            # Examen o licencia paga (paternidad, casamiento...): se paga la jornada planificada.
            return {'total_worked_min': 0, 'payable_min': jornada_min, 'tardy_min': 0, 'rp_unpaid_min': 0, 'sick_unpaid_min': 0, 'compensation_min': 0, 'warnings': [a.novelty], 'group': g, 'exp': exp}
        if use_morning and (a.morning_in or a.morning_out):
            mi = a.morning_in or exp.get('morning_in')
            mi = self._effective_in(mi, exp.get('morning_in'), d)
            mo = a.morning_out or exp.get('morning_out')
            mm = self.diff_minutes(mi, mo) if mi and mo else None
        else:
            mm = 0
        if use_afternoon and (a.afternoon_in or a.afternoon_out):
            ai = a.afternoon_in or exp.get('afternoon_in')
            ai = self._effective_in(ai, exp.get('afternoon_in'), d)
            ao = a.afternoon_out or exp.get('afternoon_out')
            ma = self.diff_minutes(ai, ao) if ai and ao else None
        else:
            ma = 0
        total_worked = 0
        for v in (mm, ma):
            if v is None:
                continue
            if v > 0:
                total_worked += v
        if not has_active_actual:
            total_worked = planned_work_min
        tardy_min = 0
        exp_in = self.time_to_min(exp.get('morning_in') or '')
        real_in = self.time_to_min(a.morning_in or (exp.get('morning_in') or ''))
        if exp_in is not None and real_in is not None:
            tardy_min = max(0, real_in - exp_in)
        payable = max(0, total_worked + (compensation_min if total_worked > 0 else 0))
        rp_unpaid = 0
        sick_unpaid = 0
        if a.novelty == 'Razones particulares':
            req = int(a.novelty_minutes or 0)
            used_excluding_today = max(0, self.monthly_used_minutes(emp, d, 'Razones particulares') - req)
            remaining = max(0, self.RP_LIMIT_MIN_PER_MONTH - used_excluding_today)
            paid_eligible = min(req, remaining)
            missing_to_plan = max(0, jornada_min - payable)
            paid_credit = min(paid_eligible, missing_to_plan)
            payable = min(jornada_min, payable + paid_credit)
            unpaid = max(0, req - remaining)
            rp_unpaid = unpaid
            if unpaid > 0:
                warnings.append(f'! Excede RP: {unpaid} min NO pagos')
        if a.novelty == 'Enfermedad':
            req = int(a.novelty_minutes or 0)
            used_excluding_today = max(0, self.monthly_used_minutes(emp, d, 'Enfermedad') - req)
            remaining = max(0, self.SICK_LIMIT_MIN_PER_MONTH - used_excluding_today)
            paid_eligible = min(req, remaining)
            missing_to_plan = max(0, jornada_min - payable)
            paid_credit = min(paid_eligible, missing_to_plan)
            payable = min(jornada_min, payable + paid_credit)
            unpaid = max(0, req - remaining)
            sick_unpaid = unpaid
            if unpaid > 0:
                warnings.append(f'! Excede Enfermedad: {unpaid} min NO pagos')
        if a.novelty == 'Curso':
            warnings.append('Curso')
        if a.novelty == 'Tardanza' and tardy_min > 0:
            warnings.append(f'Tardanza: {tardy_min} min')
        if hday != 'LABORABLE':
            if payable < jornada_min - self.shortfall_ok_min(d) and (not (a.novelty or '').strip()):
                warnings.append('! Faltan horas: carga novedad')
            if payable > jornada_min and (not (a.notes or '').strip()):
                warnings.append('! Horas extra: justifica en notas')
        if use_morning and (a.morning_in or a.morning_out):
            mi = a.morning_in or (exp.get('morning_in') or '')
            mi = self._effective_in(mi, exp.get('morning_in'), d)
            mo = a.morning_out or (exp.get('morning_out') or '')
            mm = self.diff_minutes(mi, mo)
        else:
            mm = 0
        if use_afternoon and (a.afternoon_in or a.afternoon_out):
            ai = a.afternoon_in or (exp.get('afternoon_in') or '')
            ai = self._effective_in(ai, exp.get('afternoon_in'), d)
            ao = a.afternoon_out or (exp.get('afternoon_out') or '')
            ma = self.diff_minutes(ai, ao)
        else:
            ma = 0
        total_worked = 0
        for v in (mm, ma):
            if v is None:
                continue
            if v > 0:
                total_worked += v
        if not has_active_actual:
            total_worked = planned_work_min
        exp_start = exp.get('morning_in') or exp.get('afternoon_in') or ''
        real_start = None
        if exp.get('morning_in'):
            real_start = a.morning_in or exp_start
        elif exp.get('afternoon_in'):
            real_start = a.afternoon_in or exp_start
        exp_in = self.time_to_min(exp_start)
        real_in = self.time_to_min(real_start or '')
        tardy_min = 0
        if exp_in is not None and real_in is not None:
            grace = self.ENTRY_GRACE_MIN if self.uses_rules_v2(d) else 0
            tardy_min = max(0, real_in - (exp_in + grace))
        payable = max(0, int(total_worked) + (compensation_min if total_worked > 0 else 0))
        rp_unpaid = 0
        sick_unpaid = 0
        if a.novelty == 'Razones particulares':
            req = int(a.novelty_minutes or 0)
            used_excluding_today = max(0, self.monthly_used_minutes(emp, d, 'Razones particulares') - req)
            remaining = max(0, self.RP_LIMIT_MIN_PER_MONTH - used_excluding_today)
            paid_eligible = min(req, remaining)
            missing_to_plan = max(0, jornada_min - payable)
            paid_credit = min(paid_eligible, missing_to_plan)
            payable = min(jornada_min, payable + paid_credit)
            unpaid = max(0, req - remaining)
            rp_unpaid = unpaid
            if unpaid > 0:
                warnings.append(f'! Excede RP: {unpaid} min NO pagos')
        if a.novelty == 'Enfermedad':
            req = int(a.novelty_minutes or 0)
            used_excluding_today = max(0, self.monthly_used_minutes(emp, d, 'Enfermedad') - req)
            remaining = max(0, self.SICK_LIMIT_MIN_PER_MONTH - used_excluding_today)
            paid_eligible = min(req, remaining)
            missing_to_plan = max(0, jornada_min - payable)
            paid_credit = min(paid_eligible, missing_to_plan)
            payable = min(jornada_min, payable + paid_credit)
            unpaid = max(0, req - remaining)
            sick_unpaid = unpaid
            if unpaid > 0:
                warnings.append(f'! Excede Enfermedad: {unpaid} min NO pagos')
        if a.novelty == 'Curso':
            warnings.append('Curso')
        if a.novelty == 'Tardanza' and tardy_min > 0:
            warnings.append(f'Tardanza: {tardy_min} min')
        if hday == 'LABORABLE':
            # En feriado laborable se duplica lo realmente trabajado/computable.
            # Una novedad administrativa no debe descontar horas que sí se trabajaron.
            holiday_base = max(
                0,
                int(total_worked)
                + (compensation_min if total_worked > 0 else 0),
            )
            payable = holiday_base * 2
            rp_unpaid = 0
            sick_unpaid = 0
            warnings = [
                w for w in warnings
                if not (
                    str(w).startswith('! Excede RP:')
                    or str(w).startswith('! Excede Enfermedad:')
                )
            ]
            warnings.append('Feriado laborable: paga x2')
        elif hday == 'NO_LABORABLE':
            payable = int(jornada_min)
            warnings.append('Feriado no laborable: paga normal')
        elif hday == 'MEDIO_DIA':
            warnings.append('Feriado común: medio turno, paga normal')
        if hday != 'LABORABLE':
            if payable < jornada_min - self.shortfall_ok_min(d):
                if total_worked > 0 and (not (a.novelty or '').strip()):
                    warnings.append('! Menos horas: carga una Novedad')
            if payable > jornada_min:
                if not (a.notes or '').strip():
                    warnings.append('! Horas extra: carga Nota')
                    # Desde v2, las horas de más se pagan solo si se justifican.
                    if self.uses_rules_v2(d):
                        payable = int(jornada_min)
        return {'total_worked_min': total_worked, 'payable_min': payable, 'tardy_min': tardy_min, 'rp_unpaid_min': rp_unpaid, 'sick_unpaid_min': sick_unpaid, 'compensation_min': compensation_min, 'warnings': warnings, 'group': g, 'exp': exp}

    def attendance_has_stored_payload(self, row) -> bool:
        """
        True si el registro contiene información de asistencia realmente
        guardada. Un AUTO sin horas, novedad, notas ni consumos es sólo
        un placeholder generado por navegación.
        """
        if row is None:
            return False

        if any(
            (getattr(row, field, None) or "").strip()
            for field in (
                "morning_in",
                "morning_out",
                "afternoon_in",
                "afternoon_out",
                "novelty",
                "notes",
            )
        ):
            return True

        if int(getattr(row, "novelty_minutes", 0) or 0) != 0:
            return True

        att_id = getattr(row, "id", None)
        if att_id:
            if (
                self.AttendanceConsumption.query
                .filter_by(attendance_id=att_id)
                .count()
                > 0
            ):
                return True

        return False

    def consumptions_summary_for_attendance(self, att_id: int) -> Tuple[int, str]:
        cons = (self.AttendanceConsumption.query.filter_by(attendance_id=att_id).order_by(self.AttendanceConsumption.idx.asc()).all())
        total = sum(int(c.amount or 0) for c in cons)
        items = [c.item for c in cons if c.item]
        items_txt = ', '.join(items[:4])
        if len(items) > 4:
            items_txt += '...'
        return total, items_txt

    def attendance_summary_rows(self, start: date, end: date, employee: str, novf: str):
        q = self.Attendance.query.filter(self.Attendance.day >= start, self.Attendance.day <= end)
        if employee and employee != 'ALL':
            q = q.filter(self.Attendance.employee == employee)
        q = q.order_by(self.Attendance.day.desc(), self.Attendance.employee.asc())
        rows = []
        # Los AUTO de colaboradores dados de baja son proyecciones de la
        # planificación, no asistencias confirmadas. No deben reaparecer
        # como jornadas trabajadas en el resumen operativo.
        # Sólo colaboradores activos: los dados de baja no aparecen en pantallas
        # ni filtros. Su historial queda guardado y vuelve si se los restaura.
        active_names = {name.casefold() for name in self.active_employee_names()}
        for a in q.all():
            if (a.employee or '').strip().casefold() not in active_names:
                continue
            if (
                (getattr(a, 'mode', None) or 'AUTO').upper() == 'AUTO'
                and not self.attendance_has_stored_payload(a)
            ):
                # AUTO puede representar una jornada planificada sin consumos.
                # Mostrarla sólo si tiene horas pagables calculadas.
                if self.compute_work_minutes_and_flags(a)['payable_min'] <= 0:
                    continue

            vac = self.is_vacation(a.employee, a.day) or (a.novelty == 'Vacaciones')
            novelty_display = 'Vacaciones' if vac else (a.novelty or '')
            if novf and novf != 'ALL' and novelty_display != novf:
                continue
            g = a.group_code or self.group_for_employee_on_day(a.employee, a.day)
            exp = self.expected_times_for_employee(a.employee, a.day, a)
            mi = a.morning_in or exp['morning_in']
            mo = a.morning_out or exp['morning_out']
            ai = a.afternoon_in or exp['afternoon_in']
            ao = a.afternoon_out or exp['afternoon_out']
            calc = self.compute_work_minutes_and_flags(a)
            cons_total, cons_items = self.consumptions_summary_for_attendance(a.id)
            layout = self.turn_layout(exp)
            modalidad = 'Cortado' if layout == 'CORTADO' else ('Corrido' if layout in ('CORRIDO', 'MANANA', 'TARDE') else '—')
            rows.append({'day': a.day.isoformat(), 'employee': a.employee, 'group': g, 'layout': modalidad, 'morning': f'{mi}-{mo}'.strip('-'), 'afternoon': f'{ai}-{ao}'.strip('-'), 'payable': self.fmt_minutes(calc['payable_min']), 'novelty': novelty_display, 'notes': a.notes or '', 'cons_total': cons_total, 'cons_items': cons_items})
        return rows
