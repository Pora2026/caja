import os
import json
from functools import wraps
from io import BytesIO
from datetime import date, datetime, timedelta, UTC
from typing import Optional, Tuple
from types import SimpleNamespace

from services.backup_service import perform_backup
from services.caja_service import (
    expenses_total as caja_expenses_total,
    cash_final_value as caja_cash_final_value,
    cash_bruto as caja_cash_bruto,
    cash_neto as caja_cash_neto,
    calc_ingreso_bruto as caja_calc_ingreso_bruto,
    calc_ingreso_neto as caja_calc_ingreso_neto,
    calc_ending_calc as caja_calc_ending_calc,
)
from services.caja_flow_service import (
    prev_turn_of as caja_prev_turn_of,
    get_locked_opening_cash as caja_get_locked_opening_cash,
    is_placeholder_shift as caja_is_placeholder_shift,
    get_caja_summary as caja_get_caja_summary,
)
from services.delivery_service import (
    DELIVERY_SHIFT_PRESETS,
    delivery_hours_decimal as delivery_calc_hours_decimal,
    build_delivery_payload as delivery_build_payload,
    sanitize_delivery_payload as delivery_sanitize_payload,
)

from flask import (
    Flask, request, redirect, url_for, render_template_string,
    send_file, session, abort
)

from config import configure_app, resource_path
from routes.core_routes import (
    admin_required,
    current_user,
    login_required,
    register_core_routes,
)
from routes.mobile_routes import register_mobile_routes
from routes.attendance_routes import register_attendance_routes
from routes.attendance_io_routes import register_attendance_io_routes
from routes.caja_routes import register_caja_routes
from extensions import db
from models import (
    User,
    Shift,
    CashExpense,
    ShiftClose,
    Attendance,
    AttendanceConsumption,
    RotationConfig,
    Vacation,
    CalendarDay,
    AdvanceRequest,
)
from infrastructure.database import (
    ensure_columns_attendance as database_ensure_columns_attendance,
    ensure_columns_shift as database_ensure_columns_shift,
    ensure_columns_shift_close as database_ensure_columns_shift_close,
    ensure_columns_user_mobile as database_ensure_columns_user_mobile,
    init_db as database_init_db,
    is_sqlite as database_is_sqlite,
    seed_users as database_seed_users,
    table_columns as database_table_columns,
)
from werkzeug.security import generate_password_hash, check_password_hash


import hashlib

from openpyxl import load_workbook, Workbook
from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload

# ==============================
# CREACION CENTRAL DE LA APLICACION
# ==============================
def create_app() -> Flask:
    """Crea y configura la aplicación Flask.

    app.py permanece como punto central de ensamblaje. Los módulos externos
    aportan configuración, modelos, servicios y, en los próximos pasos,
    Blueprints que serán registrados desde esta función.
    """
    flask_app = Flask(
        __name__,
        static_folder=resource_path("static"),
        static_url_path="/static",
    )
    configure_app(flask_app)
    db.init_app(flask_app)
    return flask_app


# Compatibilidad con ejecución local y WSGI/Render: ambos siguen usando app:app.
app = create_app()
DB_PATH = app.config["DB_PATH"]


BASE_DIR = os.path.dirname(os.path.abspath(__file__))
GDRIVE_WEBHOOK_URL = "https://script.google.com/macros/s/AKfycbx_XqC6hSrA-zlzjRhVfDv93CGjMO5YhPJuzO3lQ5Djtzbln2zWONzcJIQ8R7KHyJsV/exec"


def backup_caja_payload():
    try:
        shifts = Shift.query.all()
        expenses = CashExpense.query.all()
        closes = ShiftClose.query.all()

        return {
            "exported_at": datetime.now(UTC).isoformat(),
            "shifts": [s.id for s in shifts],
            "expenses": [e.id for e in expenses],
            "closes": [c.id for c in closes],
        }
    except Exception as e:
        print("Backup payload error:", e)
        return {
            "exported_at": datetime.now(UTC).isoformat(),
            "error": str(e),
            "shifts": [],
            "expenses": [],
            "closes": [],
        }


def backup_caja_local_y_drive():
    return perform_backup(
        payload=backup_caja_payload(),
        base_dir=BASE_DIR,
        webhook_url=GDRIVE_WEBHOOK_URL,
        prefix="caja",
    )


# ==============================
# CONFIG
# ==============================

TURNS = [("MORNING", "Manana"), ("AFTERNOON", "Tarde")]
TURN_NAMES = dict(TURNS)

WEEKDAYS_ES = ["Lunes","Martes","Miercoles","Jueves","Viernes","Sabado","Domingo"]

def weekday_es(d: date) -> str:
    try:
        return WEEKDAYS_ES[d.weekday()]
    except Exception:
        return ""

CATEGORIES = [
    "Insumos urgentes",
    "Delivery / Cadete (efectivo)",
    "Mantenimiento / Varios",
    "Imprevistos",
    "Otros (requiere nota)",
]

EMPLOYEES = ["Paula", "Pato", "Lautaro", "Sofia", "Matias"]
ADMINS = ["Bernardo", "Ximena"]

MAX_CONSUMOS = 5

# Asistencia - jornada fija y grupos
JORNADA_MIN = 9 * 60 + 10  # 09:10 => 550 min

GROUP_A = {
    "morning_in": "07:55",
    "morning_out": "12:30",
    "afternoon_in": "15:55",
    "afternoon_out": "20:30",
}
GROUP_B = {
    "morning_in": "07:55",
    "morning_out": "13:00",
    "afternoon_in": "16:55",
    "afternoon_out": "21:00",
}

# Limites mensuales (pagos)
RP_LIMIT_MIN_PER_MONTH = 120                 # 2hs por mes (minutos)
SICK_LIMIT_MIN_PER_MONTH = 2 * JORNADA_MIN   # 2 dias por mes (minutos)

NOVELTY_ITEMS = [
    "",  # normal
    "Tardanza",
    "Inasistencia",
    "Razones particulares",
    "Enfermedad",
    "Curso",
    "Vacaciones",
    "Delivery",
    "Otros",
]

# ==============================
# MODELOS
# ==============================
# Los modelos viven en el paquete models y comparten la extension db.


# ==============================
# MIGRACIONES / SEED
# ==============================
# Wrappers de compatibilidad: la implementacion vive en
# infrastructure/database.py y conserva las firmas historicas de app.py.
def _table_cols(table: str):
    return database_table_columns(app, table)


def is_sqlite():
    return database_is_sqlite(app)


def ensure_columns_shift():
    return database_ensure_columns_shift(app)


def ensure_columns_shift_close():
    return database_ensure_columns_shift_close(app)


def ensure_columns_user_mobile():
    return database_ensure_columns_user_mobile(app)


def ensure_columns_attendance():
    return database_ensure_columns_attendance(app)


def seed_users():
    return database_seed_users(EMPLOYEES, ADMINS)


def init_db():
    return database_init_db(app, EMPLOYEES, ADMINS)


# ==============================
# ADELANTOS: SINCRONIZACION CON ASISTENCIA
# ==============================
def sync_advance_to_attendance(ar) -> None:
    """Al aprobar un adelanto, lo refleja como consumo en Asistencia (como se carga manualmente).
    - Dia: requested_for_date
    - Empleado: username del solicitante
    - Item: 'adelanto'
    - Amount: amount_requested
    """
    emp = (User.query.get(ar.user_id).username or "").strip()
    if not emp:
        return
    day_obj = ar.requested_for_date
    # Asegurar fila de asistencia
    row = Attendance.query.filter_by(day=day_obj, employee=emp).first()
    if not row:
        row = Attendance(day=day_obj, employee=emp, mode="AUTO")
        db.session.add(row)
        db.session.flush()
    # Buscar proximo idx disponible
    cons = AttendanceConsumption.query.filter_by(attendance_id=row.id).order_by(AttendanceConsumption.idx.asc()).all()
    used = {c.idx for c in cons}
    idx = 1
    while idx in used and idx <= MAX_CONSUMOS:
        idx += 1
    if idx > MAX_CONSUMOS:
        # si esta lleno, sobreescribimos el ultimo
        AttendanceConsumption.query.filter_by(attendance_id=row.id, idx=MAX_CONSUMOS).delete()
        idx = MAX_CONSUMOS
    db.session.add(AttendanceConsumption(attendance_id=row.id, idx=idx, item="adelanto", amount=int(ar.amount_requested or 0)))


# ==============================
# PORA Mobile (PIN)
# ==============================

MOBILE_SESSION_KEY = "m_user_id"

def mobile_current_user():
    uid = session.get(MOBILE_SESSION_KEY)
    return User.query.get(uid) if uid else None

def mobile_login_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not mobile_current_user():
            return redirect(url_for("m_login"))
        return fn(*args, **kwargs)
    return wrapper

def _pin_fingerprint(pin: str) -> str:
    # Fingerprint deterministico (para busqueda y unicidad) usando SECRET_KEY como "pepper".
    # NO guarda el PIN en claro.
    secret = (app.config.get("SECRET_KEY") or "").encode("utf-8")
    p = (pin or "").strip().encode("utf-8")
    return hashlib.sha256(secret + b"::" + p).hexdigest()

def set_mobile_pin(user: User, pin: str):
    pin = (pin or "").strip()
    if not (pin.isdigit() and len(pin) == 4):
        raise ValueError("El PIN debe tener 4 digitos.")
    fp = _pin_fingerprint(pin)
    # Unicidad (no permitir duplicados)
    exists = User.query.filter(User.mobile_pin_fingerprint == fp, User.id != user.id).first()
    if exists:
        raise ValueError("PIN en uso. Proba otra combinacion.")
    user.mobile_pin_hash = generate_password_hash(pin)
    user.mobile_pin_fingerprint = fp
    user.mobile_pin_attempts = 0
    user.mobile_pin_locked_until = None

def check_mobile_pin(user: User, pin: str) -> bool:
    if not user or not user.mobile_pin_hash:
        return False
    return check_password_hash(user.mobile_pin_hash, (pin or "").strip())

def is_mobile_locked(user: User) -> bool:
    if not user:
        return False
    until = user.mobile_pin_locked_until
    return bool(until and until > datetime.utcnow())

# ==============================
# UTILS
# ==============================
def parse_day_param(d_str: str):
    if not d_str:
        dd = date.today()
        return dd, dd.isoformat()
    try:
        dd = date.fromisoformat(d_str)
        return dd, d_str
    except Exception:
        dd = date.today()
        return dd, dd.isoformat()

def parse_range_params(start_s: str, end_s: str):
    today = date.today()
    default_end = today
    default_start = today - timedelta(days=14)
    start = date.fromisoformat(start_s) if start_s else default_start
    end = date.fromisoformat(end_s) if end_s else default_end
    if start > end:
        start, end = end, start
    return start, end

def to_int(v):
    v = (v or "").strip()
    return int(v) if v != "" else 0

def safe_int(v):
    v = (v or "").strip()
    if v == "":
        return None
    try:
        return int(v)
    except:
        return None

def safe_float(v):
    v = (v or "").strip().replace(",", ".")
    if v == "":
        return None
    try:
        return float(v)
    except:
        return None

def fmt_money(n) -> str:
    if n is None:
        n = 0
    try:
        n = int(n)
    except:
        n = 0
    s = f"{n:,}".replace(",", ".")
    return f"$ {s}"

app.jinja_env.filters["money"] = fmt_money

def weekday_es(value) -> str:
    """Return weekday name in Spanish for a date/datetime/ISO-date string."""
    if value is None:
        return ""
    try:
        import datetime as _dt
        if isinstance(value, _dt.datetime):
            d = value.date()
        elif isinstance(value, _dt.date):
            d = value
        else:
            # accept 'YYYY-MM-DD' or 'YYYY-MM-DD ...'
            s = str(value).strip()
            s = s[:10]
            d = _dt.datetime.strptime(s, "%Y-%m-%d").date()
        names = ["Lunes","Martes","Miercoles","Jueves","Viernes","Sabado","Domingo"]
        return names[d.weekday()]
    except Exception:
        return ""
app.jinja_env.filters["weekday_es"] = weekday_es

def responsible_name(value) -> str:
    """Normalize responsible display; fallback to 'Bernardo' when missing or numeric."""
    s = "" if value is None else str(value).strip()
    if not s:
        return "Bernardo"
    # numeric-like?
    try:
        float(s.replace(",", "."))
        # if it parses to float and contains only digits/dot/comma, treat as invalid name
        if re.fullmatch(r"[0-9]+([\.,][0-9]+)?", s):
            return "Bernardo"
    except Exception:
        pass
    return s
app.jinja_env.filters["responsible_name"] = responsible_name


# Make helper available in Jinja templates
try:
    app.jinja_env.globals["responsible_name"] = responsible_name
except Exception:
    pass

def valid_time_str(t: str) -> bool:
    if not t:
        return True
    if len(t) != 5 or t[2] != ":":
        return False
    hh, mm = t.split(":")
    if not (hh.isdigit() and mm.isdigit()):
        return False
    h = int(hh); m = int(mm)
    return 0 <= h <= 23 and 0 <= m <= 59

def time_to_min(t: str) -> Optional[int]:
    if not t or not valid_time_str(t):
        return None
    hh, mm = map(int, t.split(":"))
    return hh * 60 + mm

def diff_minutes(t_in: str, t_out: str):
    mi = time_to_min(t_in)
    mo = time_to_min(t_out)
    if mi is None or mo is None:
        return None
    return mo - mi

# Wrappers de compatibilidad: los helpers horarios generales de Asistencia
# permanecen en app.py. La logica exclusiva de delivery vive en su servicio.
def delivery_hours_decimal(hour_in: Optional[str], hour_out: Optional[str]) -> float:
    return delivery_calc_hours_decimal(hour_in, hour_out)


def build_delivery_payload(shift_row: Shift) -> dict:
    return delivery_build_payload(
        shift_row.delivery_data_json,
        shift_row.hour_shift,
        shift_row.hour_in,
        shift_row.hour_out,
    )

def fmt_minutes(m):
    if m is None:
        return "-"
    sign = "-" if m < 0 else ""
    m = abs(int(m))
    return f"{sign}{m//60:02d}:{m%60:02d}"

def emp_key(name: str) -> str:
    return (
        name.lower()
        .replace("a","a").replace("e","e").replace("i","i")
        .replace("o","o").replace("u","u")
        .replace(" ", "_")
    )
import re

def _parse_amount_to_int(s: str) -> int:
    # "$40.000" / "$40,000" / "$40000" -> 40000
    s = (s or "").strip()
    s = s.replace(".", "").replace(",", "")
    digits = re.findall(r"\d+", s)
    return int("".join(digits)) if digits else 0

def extract_consumptions_from_notes(notes: str, max_items: int = 5):
    """
    Detecta patrones tipo: 'lata $790', 'adelanto $40.000'
    Separadores permitidos entre items: '/', '|', ','
    Devuelve: [(item, amount_int), ...]
    """
    if not notes:
        return []
    txt = str(notes).strip()
    if "$" not in txt:
        return []

    parts = re.split(r"[\/\|,]+", txt)
    out = []
    for p in parts:
        p = p.strip()
        if "$" not in p:
            continue

        m = re.search(r"(?P<item>.*?)(\$)\s*(?P<amt>[\d\.\,]+)", p)
        if not m:
            continue

        item = (m.group("item") or "").strip() or "Consumo"
        amt = _parse_amount_to_int(m.group("amt"))
        if amt <= 0:
            continue

        out.append((item[:120], amt))
        if len(out) >= max_items:
            break

    return out
def extract_consumptions_and_clean_notes(notes: str, max_items: int = 5):
    """
    Devuelve (consumos, notes_limpias)
    - consumos: [(item, amount_int), ...]
    - notes_limpias: texto sin los $monto (mantiene lo descriptivo)
    """
    if notes is None:
        return [], None

    txt = str(notes).strip()
    if txt == "":
        return [], None

    cons = extract_consumptions_from_notes(txt, max_items=max_items)
    if not cons:
        return [], txt

    # limpiar: remover "$ 12.345" del texto pero dejar el item
    cleaned_parts = []
    parts = re.split(r"[\/\|,]+", txt)

    for p in parts:
        p = p.strip()
        if "$" in p:
            # borra el "$123" (con puntos/comas) y espacios alrededor
            p2 = re.sub(r"\$\s*[\d\.\,]+", "", p).strip()
            if p2:
                cleaned_parts.append(p2)
        else:
            if p:
                cleaned_parts.append(p)

    notes_clean = " / ".join(cleaned_parts).strip()
    return cons, (notes_clean if notes_clean else None)

# ==============================
# CAJA UTILS
# ==============================
# Wrappers de compatibilidad: app.py conserva las firmas públicas actuales,
# pero la lógica financiera vive en services/caja_service.py.
def expenses_total(shift_id: int) -> int:
    return caja_expenses_total(shift_id, CashExpense)


def cash_final_value(s: Shift) -> int:
    return caja_cash_final_value(s, ShiftClose)


def cash_bruto(s: Shift, cash_final: Optional[int] = None) -> int:
    return caja_cash_bruto(s, ShiftClose, cash_final=cash_final)


def cash_neto(s: Shift) -> int:
    return caja_cash_neto(s)


def calc_ingreso_bruto(s: Shift, egresos: int, cash_final: Optional[int] = None) -> int:
    return caja_calc_ingreso_bruto(
        s,
        egresos,
        ShiftClose,
        cash_final=cash_final,
    )


def calc_ingreso_neto(
    s: Shift,
    egresos: Optional[int] = None,
    cash_final: Optional[int] = None,
) -> int:
    return caja_calc_ingreso_neto(
        s,
        ShiftClose,
        CashExpense,
        egresos=egresos,
        cash_final=cash_final,
    )


def calc_ending_calc(cash_final: int, withdrawn: int) -> int:
    return caja_calc_ending_calc(cash_final, withdrawn)


def prev_turn_of(day_obj: date, turn_code: str):
    return caja_prev_turn_of(day_obj, turn_code)

def get_locked_opening_cash(day_obj: date, turn_code: str):
    return caja_get_locked_opening_cash(
        day_obj,
        turn_code,
        Shift,
        ShiftClose,
    )

def can_edit_close(u: User, close_row: ShiftClose) -> bool:
    """Permite re-ediciones del cierre (admin y no-admin).

    Antes se limitaba a 1 edicion para no-admin. A pedido, se habilita
    edicion ilimitada y se conserva el registro de quien edito (edited_by/at).
    """
    if not u or not close_row:
        return False
    return True

# ==============================
# ASISTENCIA: GRUPOS / VACACIONES / CUPOS
# ==============================
def week_monday(d: date) -> date:
    return d - timedelta(days=d.weekday())

def rotation_config_get() -> Optional[RotationConfig]:
    return RotationConfig.query.order_by(RotationConfig.id.desc()).first()

def parse_week0_map(s: str) -> dict:
    m = {}
    if not s:
        return m
    parts = [p.strip() for p in s.split(",") if p.strip()]
    for p in parts:
        if ":" in p:
            emp, g = p.split(":", 1)
            emp = emp.strip()
            g = g.strip().upper()
            if emp and g in ("A","B"):
                m[emp] = g
    return m

def make_week0_map_str(m: dict) -> str:
    out = []
    for emp in EMPLOYEES:
        g = (m.get(emp) or "A").upper()
        if g not in ("A","B"):
            g = "A"
        out.append(f"{emp}:{g}")
    return ",".join(out)

def group_for_employee_on_day(emp: str, d: date) -> str:
    cfg = rotation_config_get()
    if not cfg or not cfg.week0_map:
        return "A"
    week0 = parse_week0_map(cfg.week0_map)
    base = week0.get(emp, "A")
    base = base if base in ("A","B") else "A"
    monday = week_monday(d)
    monday0 = week_monday(cfg.created_at.date())
    weeks = (monday - monday0).days // 7
    if weeks % 2 == 0:
        return base
    return "B" if base == "A" else "A"

def expected_times_for_group(g: str, d: Optional[date]=None):
    # Monday-Friday: normal groups
    if d is not None and d.weekday() == 5:
        # Saturday: reduced schedule 05:05.
        # Group A works in the morning, Group B works in the afternoon.
        if g == "A":
            return {
                "morning_in": "07:55",
                "morning_out": "13:00",
                "afternoon_in": "",
                "afternoon_out": "",
            }
        return {
            "morning_in": "",
            "morning_out": "",
            "afternoon_in": "15:55",
            "afternoon_out": "21:00",
        }

    return GROUP_A if g == "A" else GROUP_B

def is_vacation(emp: str, d: date) -> bool:
    v = Vacation.query.filter(
        Vacation.employee == emp,
        Vacation.start_day <= d,
        Vacation.end_day >= d
    ).first()
    return bool(v)

def month_range(d: date) -> Tuple[date, date]:
    start = d.replace(day=1)
    if start.month == 12:
        end = date(start.year + 1, 1, 1) - timedelta(days=1)
    else:
        end = date(start.year, start.month + 1, 1) - timedelta(days=1)
    return start, end
SATURDAY_MIN = 5 * 60 + 5  # 05:05 => 305 min

def jornada_min_for_day(d: date) -> int:
    # 0=lunes ... 5=sabado ... 6=domingo
    if d.weekday() == 5:
        return SATURDAY_MIN
    return JORNADA_MIN

def get_holiday_type(d: date) -> str:
    row = CalendarDay.query.filter_by(day=d).first()
    return (row.holiday_type or "") if row else ""

def set_holiday_type(d: date, htype: str):
    row = CalendarDay.query.filter_by(day=d).first()
    if not row:
        row = CalendarDay(day=d, holiday_type=htype or "")
        db.session.add(row)
    else:
        row.holiday_type = htype or ""

def monthly_used_minutes(emp: str, d: date, novelty_name: str) -> int:
    start, end = month_range(d)
    q = Attendance.query.filter(
        Attendance.employee == emp,
        Attendance.day >= start,
        Attendance.day <= end,
        Attendance.novelty == novelty_name
    ).all()
    return sum(int(a.novelty_minutes or 0) for a in q)
def compute_work_minutes_and_flags(a) -> dict:
    emp = a.employee
    d = a.day
    warnings = []

    g = a.group_code or group_for_employee_on_day(emp, d)
    exp = expected_times_for_group(g, d)  # OJO: tu funcion ya recibe (g,d)
    jornada_min = jornada_min_for_day(d)
    hday = (get_holiday_type(d) or "").upper().strip()  # "", "LABORABLE", "NO_LABORABLE"

    # Vacaciones (tabla Vacation o novedad)
    if a.novelty == "Vacaciones" or is_vacation(emp, d):
        return {
            "total_worked_min": jornada_min,
            "payable_min": jornada_min,
            "tardy_min": 0,
            "rp_unpaid_min": 0,
            "sick_unpaid_min": 0,
            "warnings": ["Vacaciones"],
            "group": g,
            "exp": exp,
        }

    # Inasistencia
    if a.novelty == "Inasistencia":
        return {
            "total_worked_min": 0,
            "payable_min": 0,
            "tardy_min": 0,
            "rp_unpaid_min": 0,
            "sick_unpaid_min": 0,
            "warnings": ["Inasistencia"],
            "group": g,
            "exp": exp,
        }

    # Delivery (pago aparte) - no computa horas
    if a.novelty == "Delivery":
        return {
            "total_worked_min": 0,
            "payable_min": 0,
            "tardy_min": 0,
            "rp_unpaid_min": 0,
            "sick_unpaid_min": 0,
            "warnings": ["Delivery (pago aparte)"],
            "group": g,
            "exp": exp,
        }

    # =========================
    # Calculo de minutos trabajados
    # =========================

    # Manana
    if a.morning_in or a.morning_out:
        mi = a.morning_in or exp.get("morning_in")
        mo = a.morning_out or exp.get("morning_out")
        mm = diff_minutes(mi, mo) if (mi and mo) else None
    else:
        mm = 0

    # Tarde
    if a.afternoon_in or a.afternoon_out:
        ai = a.afternoon_in or exp.get("afternoon_in")
        ao = a.afternoon_out or exp.get("afternoon_out")
        ma = diff_minutes(ai, ao) if (ai and ao) else None
    else:
        ma = 0

    total_worked = 0
    for v in (mm, ma):
        if v is None:
            continue
        if v > 0:
            total_worked += v

    # Si no cargo nada (ni manana ni tarde), asumimos jornada completa
    if not (a.morning_in or a.morning_out or a.afternoon_in or a.afternoon_out):
        total_worked = jornada_min

    # =========================
    # Tardanza (contra horario esperado)
    # =========================
    tardy_min = 0
    exp_in = time_to_min(exp.get("morning_in") or "")
    real_in = time_to_min(a.morning_in or (exp.get("morning_in") or ""))
    if exp_in is not None and real_in is not None:
        tardy_min = max(0, real_in - exp_in)

    payable = max(0, total_worked)

    # =========================
    # Reglas de cupos / descuentos
    # =========================
    rp_unpaid = 0
    sick_unpaid = 0

    if a.novelty == "Razones particulares":
        req = int(a.novelty_minutes or 0)
        used_excluding_today = max(0, monthly_used_minutes(emp, d, "Razones particulares") - req)
        remaining = max(0, RP_LIMIT_MIN_PER_MONTH - used_excluding_today)
        unpaid = max(0, req - remaining)
        rp_unpaid = unpaid
        if unpaid > 0:
            warnings.append(f"! Excede RP: {unpaid} min NO pagos")
        payable = max(0, payable - unpaid)

    if a.novelty == "Enfermedad":
        req = int(a.novelty_minutes or 0)
        used_excluding_today = max(0, monthly_used_minutes(emp, d, "Enfermedad") - req)
        remaining = max(0, SICK_LIMIT_MIN_PER_MONTH - used_excluding_today)
        unpaid = max(0, req - remaining)
        sick_unpaid = unpaid
        if unpaid > 0:
            warnings.append(f"! Excede Enfermedad: {unpaid} min NO pagos")
        payable = max(0, payable - unpaid)

    if a.novelty == "Curso":
        warnings.append("Curso")

    if a.novelty == "Tardanza" and tardy_min > 0:
        warnings.append(f"Tardanza: {tardy_min} min")

    # =========================
    # Validaciones "de gestion" (avisos)
    # =========================
    # Si faltan horas y no hay novedad -> warning
    if payable < jornada_min and not (a.novelty or "").strip():
        warnings.append("! Faltan horas: carga novedad")

    # Si sobran horas y no hay notas -> warning
    if payable > jornada_min and not (a.notes or "").strip():
        warnings.append("! Horas extra: justifica en notas")

    # Manana
    if a.morning_in or a.morning_out:
        mi = a.morning_in or (exp.get("morning_in") or "")
        mo = a.morning_out or (exp.get("morning_out") or "")
        mm = diff_minutes(mi, mo)
    else:
        mm = 0

    # Tarde
    if a.afternoon_in or a.afternoon_out:
        ai = a.afternoon_in or (exp.get("afternoon_in") or "")
        ao = a.afternoon_out or (exp.get("afternoon_out") or "")
        ma = diff_minutes(ai, ao)
    else:
        ma = 0

    # Sumar solo minutos positivos
    total_worked = 0
    for v in (mm, ma):
        if v is None:
            continue
        if v > 0:
            total_worked += v

    # Si no cargo nada en ningun bloque, asumimos jornada completa del dia
    if not (a.morning_in or a.morning_out or a.afternoon_in or a.afternoon_out):
        total_worked = jornada_min

    # Tardanza: contra el inicio esperado del bloque que corresponda
    exp_start = exp.get("morning_in") or exp.get("afternoon_in") or ""
    real_start = None
    if exp.get("morning_in"):
        real_start = a.morning_in or exp_start
    elif exp.get("afternoon_in"):
        real_start = a.afternoon_in or exp_start

    exp_in = time_to_min(exp_start)
    real_in = time_to_min(real_start or "")
    tardy_min = 0
    if exp_in is not None and real_in is not None:
        tardy_min = max(0, real_in - exp_in)

    payable = max(0, int(total_worked))

    rp_unpaid = 0
    sick_unpaid = 0

    if a.novelty == "Razones particulares":
        req = int(a.novelty_minutes or 0)
        used_excluding_today = max(0, monthly_used_minutes(emp, d, "Razones particulares") - req)
        remaining = max(0, RP_LIMIT_MIN_PER_MONTH - used_excluding_today)
        unpaid = max(0, req - remaining)
        rp_unpaid = unpaid
        if unpaid > 0:
            warnings.append(f"! Excede RP: {unpaid} min NO pagos")
        payable = max(0, payable - unpaid)

    if a.novelty == "Enfermedad":
        req = int(a.novelty_minutes or 0)
        used_excluding_today = max(0, monthly_used_minutes(emp, d, "Enfermedad") - req)
        remaining = max(0, SICK_LIMIT_MIN_PER_MONTH - used_excluding_today)
        unpaid = max(0, req - remaining)
        sick_unpaid = unpaid
        if unpaid > 0:
            warnings.append(f"! Excede Enfermedad: {unpaid} min NO pagos")
        payable = max(0, payable - unpaid)

    if a.novelty == "Curso":
        warnings.append("Curso")

    if a.novelty == "Tardanza" and tardy_min > 0:
        warnings.append(f"Tardanza: {tardy_min} min")

    # Reglas de feriado
    if hday == "LABORABLE":
        payable = int(payable) * 2
        warnings.append("Feriado laborable: paga x2")
    elif hday == "NO_LABORABLE":
        payable = int(jornada_min)
        warnings.append("Feriado no laborable: paga normal")

    # Reglas de control: menos horas => debe haber novedad
    if total_worked < jornada_min:
        if total_worked > 0 and not (a.novelty or "").strip():
            warnings.append("! Menos horas: carga una Novedad")

    # Mas horas => debe haber nota
    if total_worked > jornada_min:
        if not (a.notes or "").strip():
            warnings.append("! Horas extra: carga Nota")

    return {
        "total_worked_min": total_worked,
        "payable_min": payable,
        "tardy_min": tardy_min,
        "rp_unpaid_min": rp_unpaid,
        "sick_unpaid_min": sick_unpaid,
        "warnings": warnings,
        "group": g,
        "exp": exp,
    }

def consumptions_summary_for_attendance(att_id: int) -> Tuple[int, str]:
    cons = (
        AttendanceConsumption.query
        .filter_by(attendance_id=att_id)
        .order_by(AttendanceConsumption.idx.asc())
        .all()
    )
    total = sum(int(c.amount or 0) for c in cons)
    items = [c.item for c in cons if c.item]
    items_txt = ", ".join(items[:4])
    if len(items) > 4:
        items_txt += "..."
    return total, items_txt

# ==============================
# BASE CSS
# ==============================
BASE_CSS = """
<style>
  body{font-family:Arial, sans-serif; margin:24px auto; padding:0 12px; color:#111;}
  a{color:#5a2ca0; text-decoration:none;}
  a:hover{text-decoration:underline;}
  table{border-collapse:collapse; width:100%;}
  th,td{border:1px solid #ddd; padding:10px; font-size:14px; vertical-align:middle;}
  th{background:#f3f3f3; text-align:left;}

  /* Compact tables to show more rows (used in Resumen de cierres) */
  .tight th,.tight td{padding:6px 8px; font-size:13px;}
  .tight th{white-space:nowrap;}
  .nowrap{white-space:nowrap;}

  .muted{color:#666; font-size:12px;}
  .btn{display:inline-block; padding:8px 12px; border:1px solid #bbb; border-radius:10px; background:#f6f6f6; cursor:pointer; color:#111; text-decoration:none;}
  .btn:hover{background:#ececec;}
  .badge{padding:3px 10px; border-radius:999px; font-size:12px; display:inline-block; border:1px solid transparent;}
  .badge-ok{background:#c8f3d6; color:#0f5132; border-color:#85d9a1;}
  .badge-warn{background:#ffe2b8; color:#7a4b00; border-color:#ffbf66;}
  .badge-open{background:#ffe9a6; color:#5f4b00; border-color:#ffd255;}
  .badge-closed{background:#bfead3; color:#0f5132; border-color:#7ad2a4;}
  .box{border:1px solid #d0d0d0; border-radius:12px; padding:12px; background:#fafafa;}
  .row{display:flex; gap:14px; flex-wrap:wrap; align-items:center;}
  .top{display:flex; gap:16px; align-items:center; justify-content:space-between; flex-wrap:wrap;}
  .logo{display:flex; gap:12px; align-items:center;}
  .logo img{height:60px; border-radius:10px;}
  h1,h2,h3{margin:12px 0;}
  input,select,button,textarea{font-family:inherit;}
  .net-soft{background:#dff5e6;}
  .vac-row{background:#d9d9d9;}
  .warn-row{background:#ffd9c7;}
  .preset{color:#777 !important;}
  .preset::-webkit-datetime-edit{color:#777;}
  .preset:hover{color:#111 !important;}
  .preset:hover::-webkit-datetime-edit{color:#111;}
  .chip{display:inline-block; padding:2px 8px; border-radius:999px; font-size:12px; border:1px solid #bbb;}
  .chip-rp{background:#ffd7a6; border-color:#ffb866;}
  .chip-vac{background:#cfcfcf; border-color:#a9a9a9;}
  .chip-curso{background:#cfe7ff; border-color:#89bfff;}
</style>
"""

# ==============================
# RUTAS CENTRALES: AUTH / PANEL / HEALTH
# ==============================
register_core_routes(
    app,
    base_css=BASE_CSS,
    backup_callback=backup_caja_local_y_drive,
)


# ==============================
# PORA MOBILE - ADMINISTRACION DE PIN
# ==============================
ADMIN_PIN_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><title>PIN Mobile</title>{{ base_css|safe }}</head>
<body style="max-width:900px;">
  <div class="top">
    <div>
      <h2 style="margin:0;">PIN Mobile (PORA Mobile)</h2>
      <div class="muted"><a href="{{ url_for('home') }}"><- Volver al menu</a></div>
    </div>
  </div>

  <div class="box" style="margin-top:10px;">
    <b>Reglas</b>
    <ul class="muted">
      <li>PIN de 4 digitos (solo numeros).</li>
      <li>No se permiten PIN duplicados.</li>
      <li>Si cambias un PIN, el anterior queda libre automaticamente.</li>
    </ul>
  </div>

  {% if msg %}<div class="box" style="border-color:#7ad2a4;background:#dff5e6;"><b>{{msg}}</b></div>{% endif %}
  {% if err %}<div class="box" style="border-color:#ffb866;background:#ffe6d6;"><b>Error:</b> {{err}}</div>{% endif %}

  <table style="margin-top:12px;">
    <tr><th>Usuario</th><th>Rol</th><th>PIN actual</th><th>Asignar / Cambiar PIN</th></tr>
    {% for u in users %}
      <tr>
        <td><b>{{u.username}}</b></td>
        <td>{{u.role}}</td>
        <td>{{ "Si" if u.mobile_pin_hash else "-" }}</td>
        <td>
          <form method="post" style="display:flex; gap:8px; align-items:center; flex-wrap:wrap;">
            <input type="hidden" name="uid" value="{{u.id}}">
            <input type="text" name="pin" inputmode="numeric" pattern="\\d{4}" maxlength="4" placeholder="4 digitos" required style="width:120px; padding:8px;">
            <button class="btn">Guardar</button>
          </form>
        </td>
      </tr>
    {% endfor %}
    
  </table>
</body>
</html>
"""


# ==============================
# PORA Mobile - UI (fase 1)
# ==============================

MOBILE_BASE_CSS = """
<style>
  body{font-family:Arial, sans-serif; margin:0; padding:0; background:#0f0f14; color:#fff; overflow-x:hidden;}
  .wrap{max-width:560px; margin:0 auto; padding:18px 14px 28px; box-sizing:border-box;}
  .card{background:#171722; border:1px solid rgba(255,255,255,0.08); border-radius:18px; padding:16px; box-shadow: 0 10px 30px rgba(0,0,0,0.25); max-width: 100%; box-sizing: border-box;overflow-x: hidden;}
  .title{font-size:26px; font-weight:800; margin:0 0 6px;}
  .sub{color:rgba(255,255,255,0.7); font-size:13px; margin:0 0 14px;}
  .err{background:rgba(255,90,90,0.18); border:1px solid rgba(255,90,90,0.35); padding:10px 12px; border-radius:14px; margin:10px 0;}
  .ok{background:rgba(90,255,140,0.16); border:1px solid rgba(90,255,140,0.35); padding:10px 12px; border-radius:14px; margin:10px 0;}
  .btn{display:block; width:100%; padding:14px 14px; border-radius:16px; border:1px solid rgba(255,255,255,0.12); background:#2a2a3a; color:#fff; font-weight:700; font-size:16px; cursor:pointer; text-align:center; text-decoration:none;}
  .btn:active{transform:scale(0.99);}
  .btn2{display:block; width:100%; padding:12px 14px; border-radius:16px; border:1px solid rgba(255,255,255,0.12); background:transparent; color:rgba(255,255,255,0.85); font-weight:700; font-size:14px; cursor:pointer; text-align:center; text-decoration:none;}
  input,textarea{width:100%; padding:14px 14px; border-radius:16px; border:1px solid rgba(255,255,255,0.14); background:#101018; color:#fff; font-size:16px; box-sizing:border-box;}
  textarea{min-height:88px; resize:vertical;}
  label{display:block; font-size:12px; color:rgba(255,255,255,0.7); margin:12px 0 6px;}
  .grid{display:grid; gap:10px;}
  .muted{color:rgba(255,255,255,0.65); font-size:12px;}
  .row{display:flex; gap:10px;}
  .pill{display:inline-block; padding:6px 10px; border-radius:999px; background:rgba(255,255,255,0.08); border:1px solid rgba(255,255,255,0.10); font-size:12px;}
  table{width:100%; border-collapse:collapse; margin-top:10px;}
  th,td{border-bottom:1px solid rgba(255,255,255,0.10); padding:10px 6px; font-size:13px; vertical-align:top;}
  th{color:rgba(255,255,255,0.70); font-weight:700; text-align:left;}
  .actions{display:flex; gap:8px; flex-wrap:wrap;}
  .sbtn{padding:8px 10px; border-radius:12px; border:1px solid rgba(255,255,255,0.12); background:#2a2a3a; color:#fff; font-weight:700; cursor:pointer; font-size:12px;}
  .sbtn2{padding:8px 10px; border-radius:12px; border:1px solid rgba(255,255,255,0.12); background:transparent; color:rgba(255,255,255,0.85); font-weight:700; cursor:pointer; font-size:12px;}

  .decide-form{display:flex; flex-direction:column; gap:10px;}
  .decide-form .comment{width:100%; box-sizing:border-box; padding:10px 12px; border-radius:14px; border:1px solid rgba(255,255,255,0.12); background:rgba(255,255,255,0.06); color:#fff; font-size:14px;}
  .decide-form .actions{display:flex; gap:10px; align-items:center; justify-content:flex-start; flex-wrap:wrap;}
</style>
"""

M_LOGIN_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>PORA Mobile</title>
""" + MOBILE_BASE_CSS + """
</head>
<body>
  <div class="wrap">
    <div class="card">
      <div class="title">PORA Mobile</div>
      <div class="sub">Ingresa tu PIN para continuar</div>

      {% if err %}<div class="err"><b>{{err}}</b></div>{% endif %}
      {% if msg %}<div class="ok"><b>{{msg}}</b></div>{% endif %}

      <form method="post" class="grid" autocomplete="off">
        <label>PIN (4 digitos)</label>
        <input name="pin" inputmode="numeric" pattern="\\d{4}" maxlength="4" placeholder="****" required autofocus>
        <button class="btn" type="submit">Ingresar</button>
      </form>
      <div class="muted" style="margin-top:10px;">
        Si no tenes PIN, pediselo a un administrador.
      </div>
    </div>
  </div>
</body>
</html>
"""

M_MENU_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>PORA Mobile</title>
""" + MOBILE_BASE_CSS + """
</head>
<body>
  <div class="wrap">
    <div class="card">
      <div class="title">PORA Mobile</div>
      <div class="sub">Hola, <b>{{u.username}}</b> <span class="pill">{{u.role}}</span></div>

      <div class="grid" style="margin-top:10px;">
        <a class="btn" href="{{ url_for('m_adv_new') }}">$ Solicitar adelanto</a>
        <a class="btn2" href="{{ url_for(\'m_adv_history\') }}">[Historial] Historial de adelantos</a>

        {% if u.role == 'admin' %}
          <a class="btn2" href="{{ url_for('m_adv_admin') }}">[Admin] Aprobar / Rechazar adelantos</a>
        {% endif %}

        <form method="post" action="{{ url_for('m_logout') }}">
          <button class="btn2" type="submit">Cerrar sesion</button>
        </form>
      </div>

      <div class="muted" style="margin-top:12px;">
        (Mas adelante: asistencia, stock, etc.)
      </div>
    </div>
  </div>
</body>
</html>
"""

M_ADV_NEW_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Adelanto</title>
""" + MOBILE_BASE_CSS + """
</head>
<body>
  <div class="wrap">
    <div class="card">
      <div class="title">Adelanto</div>
      <div class="sub">Solicitud de adelanto</div>

      {% if err %}<div class="err"><b>{{err}}</b></div>{% endif %}
      {% if msg %}<div class="ok"><b>{{msg}}</b></div>{% endif %}

      <form method="post" class="grid">
        <label>Monto</label>
        <input name="amount" inputmode="numeric" placeholder="Ej: 20000" required>

        <label>Fecha de adelanto</label>
        <input name="req_date" type="date" required value="{{default_date}}">

        <label>Motivo (opcional)</label>
        <textarea name="reason" placeholder="Opcional..."></textarea>

        <button class="btn" type="submit">Enviar solicitud</button>
        <a class="btn2" href="{{ url_for('m_menu') }}">Volver</a>
      </form>
    </div>
  </div>
</body>
</html>
"""

M_ADV_ADMIN_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Adelantos</title>
""" + MOBILE_BASE_CSS + """
<style>
  /* Lista mobile mas estable que una tabla (evita desalineados) */
  .advlist{display:flex; flex-direction:column; gap:12px; margin-top:10px;}
  .advitem{border:1px solid rgba(255,255,255,0.10); background:rgba(255,255,255,0.04); border-radius:16px; padding:12px;}
  .advgrid{display:grid; grid-template-columns: 1fr 1fr; gap:10px 12px; align-items:start;}
  .advgrid .lbl{font-size:12px; opacity:.75; margin-bottom:2px;}
  .advgrid .val{font-size:14px;}
  .advgrid .span2{grid-column:1 / -1;}
  .decide-form{display:flex; flex-direction:column; gap:10px; margin-top:10px;}
  .decide-form .comment{width:100%; box-sizing:border-box; padding:10px 12px; border-radius:14px; border:1px solid rgba(255,255,255,0.12); background:rgba(255,255,255,0.06); color:#fff; font-size:14px;}
  .decide-form .actions{display:flex; gap:10px; flex-wrap:wrap;}
</style>
</head>
<body>
  <div class="wrap">
    <div class="card">
      <div class="title">Adelantos</div>
      <div class="sub">Pendientes de decision</div>

      {% if err %}<div class="err"><b>{{err}}</b></div>{% endif %}
      {% if msg %}<div class="ok"><b>{{msg}}</b></div>{% endif %}

      {% if not rows %}
        <div class="muted" style="margin-top:12px;">No hay adelantos pendientes.</div>
      {% else %}
        <div class="advlist">
          {% for a,u in rows %}
            <div class="advitem">
              <div class="advgrid">
                <div>
                  <div class="lbl">Empleado</div>
                  <div class="val"><b>{{u.username}}</b></div>
                </div>
                <div>
                  <div class="lbl">Monto</div>
                  <div class="val">{{ a.amount_requested|money }}</div>
                </div>

                <div>
                  <div class="lbl">Dia</div>
                  <div class="val">{{ a.requested_for_date|weekday_es }}</div>
                </div>
                <div>
                  <div class="lbl">Fecha</div>
                  <div class="val">{{ a.requested_for_date }}</div>
                </div>

                <div class="span2">
                  <div class="lbl">Motivo</div>
                  <div class="val muted">{{ a.reason or "-" }}</div>
                </div>
              </div>

              <form method="post" action="{{ url_for('m_adv_decide', adv_id=a.id) }}" class="decide-form">
                <input type="text" name="admin_comment" placeholder="Comentario (opcional)" class="comment">
                <div class="actions">
                  <button class="sbtn" type="submit" name="decision" value="APPROVE">Aprobar</button>
                  <button class="sbtn2" type="submit" name="decision" value="REJECT">Rechazar</button>
                </div>
              </form>
            </div>
          {% endfor %}
        </div>
      {% endif %}

      <div style="margin-top:12px;">
        <a class="btn2" href="{{ url_for('m_menu') }}">Volver</a>
      </div>
    </div>
  </div>
</body>
</html>
"""


M_ADV_HISTORY_HTML = """
<!doctype html>
<html lang="es">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Historial</title>
""" + MOBILE_BASE_CSS + """
<style>
  .hist{margin-top:10px;}
  .hist table{width:100%; border-collapse:collapse;}
  .hist th,.hist td{padding:10px 6px; border-bottom:1px solid rgba(255,255,255,0.10); vertical-align:top;}
  .pill2{display:inline-block; padding:4px 10px; border-radius:999px; border:1px solid rgba(255,255,255,0.14); font-size:12px;}
  .st-ok{background:rgba(90,255,140,0.16); border-color:rgba(90,255,140,0.35);}
  .st-no{background:rgba(255,90,90,0.16); border-color:rgba(255,90,90,0.35);}
  .st-pe{background:rgba(255,210,90,0.14); border-color:rgba(255,210,90,0.30);}
  .nowrap{white-space:nowrap;}
</style>
</head>
<body>
  <div class="wrap">
    <div class="card">
      <div class="title">Historial</div>
      <div class="sub">Adelantos registrados</div>

      <div class="hist">
        <table>
          <tr>
            {% if is_admin %}<th class="nowrap">Empleado</th>{% endif %}
            <th class="nowrap">Dia</th>
            <th class="nowrap">Fecha</th>
            <th class="nowrap">Monto</th>
            <th>Estado</th>
            <th>Comentario</th>
          </tr>
          {% for r in rows %}
            <tr>
              {% if is_admin %}<td class="nowrap">{{ r.employee }}</td>{% endif %}
              <td class="nowrap">{{ r.weekday }}</td>
              <td class="nowrap">{{ r.req_date }}</td>
              <td class="nowrap">{{ r.amount|money }}</td>
              <td>
                {% if r.status == 'APPROVED' %}
                  <span class="pill2 st-ok">Aceptado</span>
                {% elif r.status == 'REJECTED' %}
                  <span class="pill2 st-no">Rechazado</span>
                {% else %}
                  <span class="pill2 st-pe">Pendiente</span>
                {% endif %}
              </td>
              <td>{{ r.comment or '-' }}</td>
            </tr>
          {% endfor %}
          {% if not rows %}
            <tr><td colspan="{{ 6 if is_admin else 5 }}" class="muted">Sin adelantos.</td></tr>
          {% endif %}
        </table>
      </div>

      <div style="margin-top:12px;">
        <a class="btn2" href="{{ url_for('m_menu') }}">Volver</a>
      </div>
    </div>
  </div>
</body>
</html>
"""



def _mobile_fail_state():
    # Estado de bloqueo simple para intentos sin usuario (sesion anonima)
    until_iso = session.get("m_lock_until")
    if until_iso:
        try:
            until = datetime.fromisoformat(until_iso)
            if until > datetime.utcnow():
                return True, until
        except Exception:
            pass
    return False, None

def _mobile_set_lock(minutes=10):
    until = datetime.utcnow() + timedelta(minutes=minutes)
    session["m_lock_until"] = until.isoformat()
    return until


# ==============================
# REGISTRO CENTRAL DE RUTAS MOBILE
# ==============================
# Se inyecta login_required también como admin_required para conservar
# exactamente el comportamiento histórico de /admin/pin_mobile, que tenía
# dos decoradores login_required. La restricción exclusiva a administradores
# deberá corregirse en un cambio funcional independiente.
register_mobile_routes(
    app,
    db=db,
    login_required=login_required,
    admin_required=login_required,
    mobile_login_required=mobile_login_required,
    mobile_current_user=mobile_current_user,
    set_mobile_pin=set_mobile_pin,
    check_mobile_pin=check_mobile_pin,
    is_mobile_locked=is_mobile_locked,
    pin_fingerprint=_pin_fingerprint,
    mobile_fail_state=_mobile_fail_state,
    mobile_set_lock=_mobile_set_lock,
    sync_advance_to_attendance=sync_advance_to_attendance,
    backup_caja_local_y_drive=backup_caja_local_y_drive,
    safe_int=safe_int,
    weekday_es=weekday_es,
    User=User,
    AdvanceRequest=AdvanceRequest,
    BASE_CSS=BASE_CSS,
    ADMIN_PIN_HTML=ADMIN_PIN_HTML,
    M_LOGIN_HTML=M_LOGIN_HTML,
    M_MENU_HTML=M_MENU_HTML,
    M_ADV_NEW_HTML=M_ADV_NEW_HTML,
    M_ADV_ADMIN_HTML=M_ADV_ADMIN_HTML,
    M_ADV_HISTORY_HTML=M_ADV_HISTORY_HTML,
    MOBILE_SESSION_KEY=MOBILE_SESSION_KEY,
)


# ==============================
# REGISTRO CENTRAL DE RUTAS DE ASISTENCIA
# ==============================
# Adaptador transicional: usa los helpers históricos de app.py para evitar
# cualquier cambio funcional durante la extracción de rutas. En un paso
# posterior se migrará esta lógica a AttendanceCoreService con pruebas de
# paridad específicas.
attendance_service_compat = SimpleNamespace(
    emp_key=emp_key,
    rotation_config_get=rotation_config_get,
    parse_week0_map=parse_week0_map,
    make_week0_map_str=make_week0_map_str,
    group_for_employee_on_day=group_for_employee_on_day,
    expected_times_for_group=expected_times_for_group,
    is_vacation=is_vacation,
    jornada_min_for_day=jornada_min_for_day,
    get_holiday_type=get_holiday_type,
    set_holiday_type=set_holiday_type,
    compute_work_minutes_and_flags=compute_work_minutes_and_flags,
    consumptions_summary_for_attendance=consumptions_summary_for_attendance,
    attendance_summary_rows=None,
    fmt_minutes=fmt_minutes,
    diff_minutes=diff_minutes,
)

# La función de resumen histórico sigue en app.py en este paso.
def _attendance_summary_rows_compat(start, end, employee, novf):
    q = Attendance.query.filter(
        Attendance.day >= start,
        Attendance.day <= end,
    )
    if employee and employee != "ALL":
        q = q.filter(Attendance.employee == employee)

    q = q.order_by(
        Attendance.day.desc(),
        Attendance.employee.asc(),
    )

    rows = []
    for attendance_row in q.all():
        vac = (
            is_vacation(attendance_row.employee, attendance_row.day)
            or attendance_row.novelty == "Vacaciones"
        )
        novelty_display = (
            "Vacaciones"
            if vac
            else (attendance_row.novelty or "")
        )

        if novf and novf != "ALL" and novelty_display != novf:
            continue

        group = (
            attendance_row.group_code
            or group_for_employee_on_day(
                attendance_row.employee,
                attendance_row.day,
            )
        )
        expected = expected_times_for_group(
            group,
            attendance_row.day,
        )

        morning_in = attendance_row.morning_in or expected["morning_in"]
        morning_out = attendance_row.morning_out or expected["morning_out"]
        afternoon_in = attendance_row.afternoon_in or expected["afternoon_in"]
        afternoon_out = attendance_row.afternoon_out or expected["afternoon_out"]

        calc = compute_work_minutes_and_flags(attendance_row)
        cons_total, cons_items = consumptions_summary_for_attendance(
            attendance_row.id
        )

        rows.append({
            "day": attendance_row.day.isoformat(),
            "employee": attendance_row.employee,
            "group": group,
            "morning": f"{morning_in}-{morning_out}".strip("-"),
            "afternoon": f"{afternoon_in}-{afternoon_out}".strip("-"),
            "payable": fmt_minutes(calc["payable_min"]),
            "novelty": novelty_display,
            "notes": attendance_row.notes or "",
            "cons_total": cons_total,
            "cons_items": cons_items,
        })

    return rows


attendance_service_compat.attendance_summary_rows = (
    _attendance_summary_rows_compat
)

register_attendance_routes(
    app,
    db=db,
    login_required=login_required,
    current_user=current_user,
    render_template_string=render_template_string,
    request=request,
    redirect=redirect,
    url_for=url_for,
    backup_caja_local_y_drive=backup_caja_local_y_drive,
    parse_day_param=parse_day_param,
    parse_range_params=parse_range_params,
    safe_int=safe_int,
    safe_float=safe_float,
    valid_time_str=valid_time_str,
    Attendance=Attendance,
    AttendanceConsumption=AttendanceConsumption,
    RotationConfig=RotationConfig,
    Vacation=Vacation,
    EMPLOYEES=EMPLOYEES,
    MAX_CONSUMOS=MAX_CONSUMOS,
    NOVELTY_ITEMS=NOVELTY_ITEMS,
    GROUP_A=GROUP_A,
    GROUP_B=GROUP_B,
    attendance_service=attendance_service_compat,
    BASE_CSS=BASE_CSS,
)

register_attendance_io_routes(
    app,
    db=db,
    login_required=login_required,
    render_template_string=render_template_string,
    send_file=send_file,
    request=request,
    json_module=json,
    BytesIO=BytesIO,
    Workbook=Workbook,
    load_workbook=load_workbook,
    datetime_cls=datetime,
    date_cls=date,
    parse_range_params=parse_range_params,
    attendance_summary_rows=_attendance_summary_rows_compat,
    backup_caja_local_y_drive=backup_caja_local_y_drive,
    safe_int=safe_int,
    EMPLOYEES=EMPLOYEES,
    MAX_CONSUMOS=MAX_CONSUMOS,
    NOVELTY_ITEMS=NOVELTY_ITEMS,
    Attendance=Attendance,
    AttendanceConsumption=AttendanceConsumption,
    RotationConfig=RotationConfig,
    Vacation=Vacation,
    CalendarDay=CalendarDay,
    set_holiday_type=set_holiday_type,
    extract_consumptions_and_clean_notes=extract_consumptions_and_clean_notes,
    BASE_CSS=BASE_CSS,
)


@app.route("/admin/fix_responsables")
@login_required
@admin_required
def admin_fix_responsables():
    """Corrige turnos donde 'responsible' quedo con un numero (por error de carga/import).
    Heuristica: si responsible es numerico y opening_cash == 0, asumimos que ese numero era la caja inicial.
    Luego seteamos responsible con el primer admin configurado.
    """
    fixed = 0
    default_admin = ADMINS[0] if ADMINS else "Admin"
    for s in Shift.query.all():
        resp = (s.responsible or "").strip()
        if not resp:
            continue
        if resp in EMPLOYEES or resp in ADMINS:
            continue
        try:
            val = float(resp)
        except Exception:
            continue
        if int(s.opening_cash or 0) == 0 and val >= 0:
            s.opening_cash = int(round(val))
            s.responsible = default_admin
            fixed += 1
    if fixed:
        db.session.commit()
    backup_caja_local_y_drive()
    return render_template_string(
        BASE_MSG_HTML,
        base_css=BASE_CSS,
        title="Fix responsables",
        msg=f"Listo. Registros corregidos: {fixed}.",
        back=url_for("caja_index")
    )


# ==============================
# REGISTRO CENTRAL DE RUTAS DE CAJA
# ==============================
register_caja_routes(
    app,
    db=db,
    login_required=login_required,
    current_user=current_user,
    backup_caja_local_y_drive=backup_caja_local_y_drive,
    parse_day_param=parse_day_param,
    parse_range_params=parse_range_params,
    safe_int=safe_int,
    to_int=to_int,
    weekday_es=weekday_es,
    responsible_name=responsible_name,
    Shift=Shift,
    ShiftClose=ShiftClose,
    CashExpense=CashExpense,
    TURNS=TURNS,
    TURN_NAMES=TURN_NAMES,
    CATEGORIES=CATEGORIES,
    EMPLOYEES=EMPLOYEES,
    ADMINS=ADMINS,
    DB_PATH=DB_PATH,
    BASE_CSS=BASE_CSS,
    DELIVERY_SHIFT_PRESETS=DELIVERY_SHIFT_PRESETS,
    build_delivery_payload=build_delivery_payload,
    delivery_sanitize_payload=delivery_sanitize_payload,
    expenses_total=expenses_total,
    cash_bruto=cash_bruto,
    calc_ingreso_bruto=calc_ingreso_bruto,
    calc_ingreso_neto=calc_ingreso_neto,
    calc_ending_calc=calc_ending_calc,
    get_locked_opening_cash=get_locked_opening_cash,
    can_edit_close=can_edit_close,
    caja_get_caja_summary=caja_get_caja_summary,
    caja_expenses_total=caja_expenses_total,
    caja_calc_ingreso_bruto=caja_calc_ingreso_bruto,
    caja_calc_ingreso_neto=caja_calc_ingreso_neto,
    caja_cash_bruto=caja_cash_bruto,
    caja_is_placeholder_shift=caja_is_placeholder_shift,
)


# Las rutas/UI de Asistencia viven en routes/attendance_routes.py y
# routes/attendance_io_routes.py. La lógica core histórica permanece
# temporalmente arriba hasta completar su migración con pruebas de paridad.

# ==============================
# MAIN
# ==============================
if __name__ == "__main__":
    # app.py sigue siendo el punto de entrada central.
    init_db()
    port = int(os.getenv("PORT", "5050"))
    app.run(host="127.0.0.1", port=port, debug=False)
    