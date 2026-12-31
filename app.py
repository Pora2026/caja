import os
import json
import re
from functools import wraps
from io import BytesIO
from datetime import date, datetime, timedelta, UTC
from typing import Optional, Tuple

from services.backup_service import perform_backup
from services.caja_backup_payload_service import build_caja_backup_payload
from services.caja_service import (
    expenses_total as caja_expenses_total,
    cash_final_value as caja_cash_final_value,
    cash_bruto as caja_cash_bruto,
    cash_neto as caja_cash_neto,
    calc_ingreso_bruto as caja_calc_ingreso_bruto,
    calc_ingreso_neto as caja_calc_ingreso_neto,
    calc_ending_calc as caja_calc_ending_calc,
)
from services.caja_sync_service import CajaPoraSyncService
from services.caja_flow_service import (
    prev_turn_of as caja_prev_turn_of,
    get_locked_opening_cash as caja_get_locked_opening_cash,
    is_placeholder_shift as caja_is_placeholder_shift,
    get_caja_summary as caja_get_caja_summary,
)
from services.attendance_core_service import AttendanceCoreService
from services.wholesale_service import WholesaleService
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
from routes.attendance_quick_routes import register_attendance_quick_routes
from routes.rrhh_mobile_routes import register_rrhh_routes
from routes.push_routes import register_push_routes
from routes.consumption_mobile_routes import register_consumption_routes
from routes.apps_routes import register_apps_routes
from routes.orders_routes import register_orders_routes
from routes.pos_routes import register_pos_mobile_routes, register_pos_routes
from routes.production_routes import register_production_mobile_routes, register_production_routes
from services.roles import register_role_context
from routes.caja_routes import register_caja_routes
from routes.wholesale_routes import register_wholesale_routes
from extensions import db
from models import (
    User,
    Shift,
    CashExpense,
    ShiftClose,
    Attendance,
    AttendanceConsumption,
    AttendanceMark,
    RotationConfig,
    WeeklySchedule,
    Vacation,
    CalendarDay,
    AdvanceRequest,
    WholesaleCustomer,
    WholesaleProduct,
    WholesaleOrder,
    WholesaleOrderItem,
    WholesaleRecurringPlan,
    WholesaleRecurringPlanItem,
    CajaSyncOutbox,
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
    """Backup restaurable, compatible con /import/caja/json."""
    try:
        return build_caja_backup_payload(
            Shift=Shift,
            CashExpense=CashExpense,
            ShiftClose=ShiftClose,
            cash_bruto=cash_bruto,
        )
    except Exception as e:
        print("Backup payload error:", e)
        raise


def backup_caja_local_y_drive(*, force=False):
    """
    Los backups automáticos se realizan únicamente al cerrar un turno.

    Las llamadas históricas que aún existen en otras rutas quedan como no-op
    para evitar I/O local y llamadas a Google Drive en cada navegación/cambio.
    """
    if not force:
        return None
    # Pruebas (TESTING o base 'smoke'): nunca escribir ni subir a Drive, para no pisar el respaldo real.
    if app.config.get("TESTING") or "smoke" in (os.environ.get("DATABASE_URL") or ""):
        return None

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
    "Mantenimiento",
    "Varios",
    "Imprevistos",
    "Otros (requiere nota)",
]

# Categorias historicas: se aceptan al editar o importar datos viejos,
# pero ya no se ofrecen para egresos nuevos.
LEGACY_CATEGORIES = ("Mantenimiento / Varios",)

EMPLOYEES = ["Paula", "Pato", "Lautaro", "Sofia", "Matias"]
ADMINS = ["Bernardo", "Ximena"]

MAX_CONSUMOS = 5

# Asistencia - jornada fija y grupos
JORNADA_MIN = 9 * 60 + 10  # 09:10 => 550 min
SATURDAY_MIN = 5 * 60 + 5      # 05:05 => 305 min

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
RP_LIMIT_MIN_PER_EVENT = 120  # maximo 2 horas por evento
RP_LIMIT_MIN_PER_MONTH = 240                 # 2hs por mes (minutos)
SICK_LIMIT_MIN_PER_MONTH = 2 * JORNADA_MIN   # 2 dias por mes (minutos)

NOVELTY_ITEMS = [
    "",  # normal
    "Tardanza",
    "Inasistencia",
    "Razones particulares",
    "Enfermedad",
    "Curso",
    "Examen",
    "Licencia paga",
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
    if not uid:
        return None
    u = User.query.get(uid)
    if not u or int(u.is_active or 0) != 1:
        return None
    return u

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

def find_user_by_pin(pin: str):
    """Colaborador activo dueño de ese PIN, o None. Respeta el bloqueo por intentos."""
    pin = (pin or "").strip()
    if not (pin.isdigit() and len(pin) == 4):
        return None
    user = User.query.filter_by(mobile_pin_fingerprint=_pin_fingerprint(pin), is_active=1).first()
    if user is None or is_mobile_locked(user) or not check_mobile_pin(user, pin):
        return None
    return user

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

# Wrappers de compatibilidad: la logica exclusiva de delivery vive en su servicio.
def delivery_hours_decimal(hour_in: Optional[str], hour_out: Optional[str]) -> float:
    return delivery_calc_hours_decimal(hour_in, hour_out)


def build_delivery_payload(shift_row: Shift) -> dict:
    return delivery_build_payload(
        shift_row.delivery_data_json,
        shift_row.hour_shift,
        shift_row.hour_in,
        shift_row.hour_out,
    )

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
<script defer src="/mayoristas/alerts.js"></script>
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
# REGISTRO CENTRAL DE MAYORISTAS
# ==============================
wholesale_service = WholesaleService(
    db=db,
    WholesaleCustomer=WholesaleCustomer,
    WholesaleProduct=WholesaleProduct,
    WholesaleOrder=WholesaleOrder,
    WholesaleOrderItem=WholesaleOrderItem,
    WholesaleRecurringPlan=WholesaleRecurringPlan,
    WholesaleRecurringPlanItem=WholesaleRecurringPlanItem,
)

register_wholesale_routes(
    app,
    login_required=login_required,
    current_user=current_user,
    mobile_current_user=mobile_current_user,
    wholesale_service=wholesale_service,
    BASE_CSS=BASE_CSS,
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
  #install-app{position:fixed; left:14px; right:14px; bottom:14px; max-width:532px; margin:0 auto; z-index:50; background:#5a2ca0; border:0; box-shadow:0 6px 20px rgba(0,0,0,.4);}
  /* Botón de sonido de Mayoristas: arriba a la derecha, chico, para no tapar la barra de abajo. */
  #pora-wh-sound-control{top:calc(10px + env(safe-area-inset-top)) !important; bottom:auto !important; right:10px !important;}
  #pora-wh-sound-control .pora-wh-sound-toggle{padding:5px 9px !important; font-size:11px !important; opacity:.85;}
  #pora-wh-sound-control .pora-wh-sound-panel{top:38px !important; bottom:auto !important;}
</style>
<link rel="manifest" href="/m/manifest.webmanifest">
<meta name="theme-color" content="#0f0f14">
<link rel="apple-touch-icon" href="/static/m-icon-192.png">
<script>
(function(){
 if('serviceWorker' in navigator){navigator.serviceWorker.register('/m/sw.js').catch(function(){});}
 var ev=null;
 window.addEventListener('beforeinstallprompt',function(e){
  e.preventDefault(); ev=e;
  function show(){
   if(document.getElementById('install-app')){return;}
   var b=document.createElement('button'); b.id='install-app'; b.className='btn'; b.type='button';
   b.textContent='Instalar PORA en este celular';
   b.onclick=function(){ev.prompt(); ev.userChoice.finally(function(){b.remove();});};
   document.body.appendChild(b);
  }
  if(document.body){show();}else{document.addEventListener('DOMContentLoaded',show);}
 });
})();
</script>
<script defer src="/mayoristas/alerts.js"></script>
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
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover"><title>PORA Mobile</title>
""" + MOBILE_BASE_CSS + """
<style>
  .wrap{padding-bottom:90px;}
  .hd{display:flex;justify-content:space-between;align-items:center;gap:8px;}
  .tab{display:none;} .tab.on{display:block;}
  .sec{font-size:11px;font-weight:800;letter-spacing:.04em;color:rgba(255,255,255,.55);margin:16px 2px 8px;text-transform:uppercase;}
  .tiles{display:grid;grid-template-columns:1fr 1fr;gap:10px;}
  .tile{display:block;position:relative;border-radius:18px;padding:14px 10px;min-height:78px;box-sizing:border-box;text-align:center;
        background:#181824;color:#fff;text-decoration:none;border:1px solid rgba(255,255,255,.10);border-top:4px solid var(--k,#5a2ca0);
        font-weight:700;font-size:14px;cursor:pointer;font-family:inherit;width:100%;}
  .tile:active{transform:scale(.98);}
  .tile i{font-style:normal;font-size:26px;display:block;margin-bottom:4px;}
  .tile small{display:block;font-weight:500;font-size:11px;color:rgba(255,255,255,.6);margin-top:3px;}
  .tile.wide{grid-column:1/3;}
  .tile .badge{position:absolute;top:8px;right:8px;background:#dc2626;color:#fff;border-radius:999px;font-size:11px;padding:2px 7px;}
  .todo{display:flex;align-items:center;gap:10px;padding:12px;border-radius:14px;background:#181824;border:1px solid rgba(255,255,255,.10);
        color:#fff;text-decoration:none;margin-bottom:8px;font-size:14px;}
  .todo i{font-style:normal;font-size:20px;} .todo.ok{opacity:.6;} .todo.warn{border-color:#d9822b;}
  .todo small{display:block;color:rgba(255,255,255,.6);font-size:11px;}
  nav.bar{position:fixed;left:0;right:0;bottom:0;z-index:40;display:grid;grid-auto-flow:column;grid-auto-columns:1fr;
          background:#0f0f14;border-top:1px solid rgba(255,255,255,.12);padding-bottom:env(safe-area-inset-bottom);}
  nav.bar a{padding:9px 0 8px;text-align:center;font-size:11px;color:rgba(255,255,255,.6);text-decoration:none;}
  nav.bar a i{font-style:normal;font-size:20px;display:block;}
  nav.bar a.on{color:#fff;font-weight:800;background:rgba(90,44,160,.35);}
  #install-app{bottom:80px;}
</style>
</head>
<body>
  <div class="wrap">
    <div class="hd">
      <div><div class="title" id="tab-title">PORA</div>
      <div class="sub">Hola, <b>{{u.username}}</b> <span class="pill">{{ role_txt or u.role }}</span></div></div>
    </div>

    {# ---------------- INICIO ---------------- #}
    <section class="tab" id="t-inicio" data-title="🏠 Inicio">
      {% if u.role == 'user' %}
        <div class="tiles"><a class="tile wide" style="--k:#16a34a" href="{{ url_for('m_attendance') }}"><i>🕒</i>Marcar asistencia<small>entrada y salida</small></a></div>
      {% endif %}

      {% set has_pend = (show_stock and st) or (is_manager and cons_pending) or (u.role == 'admin' and pending) or (u.role == 'admin' and pay_alerts) %}
      {% if has_pend %}
      <div class="sec">Pendiente</div>
      {% if show_stock and st %}
        <a class="todo {{ 'ok' if st.production else '' }}" href="{{ url_for('m_stock') }}"><i>{{ '✅' if st.production else '🥐' }}</i>
          <div>Producción de hoy<small>{% if st.production %}{{ st.production }} carga(s){% else %}todavía no se cargó nada{% endif %}</small></div></a>
        <a class="todo ok" href="{{ url_for('m_waste') }}"><i>🗑</i>
          <div>Merma de hoy<small>{% if st.waste %}{{ st.waste }} carga(s){% else %}sin merma: cargá solo si hubo{% endif %}</small></div></a>
        <a class="todo {{ 'ok' if st.count_done else 'warn' }}" href="{{ url_for('m_count') }}"><i>{{ '✅' if st.count_done else '📋' }}</i>
          <div>Conteo semanal<small>{% if st.count_done %}listo esta semana{% else %}faltan {{ st.count_missing }} insumo(s), hasta el {{ st.week_end }}{% endif %}</small></div></a>
      {% endif %}
      {% if is_manager and cons_pending %}
        <a class="todo warn" href="{{ url_for('m_consumptions_admin') }}"><i>🍽</i><div>Consumos para aprobar<small>{{ cons_pending }} pendiente(s)</small></div></a>
      {% endif %}
      {% if u.role == 'admin' and pending %}
        <a class="todo warn" href="{{ url_for('m_adv_admin') }}"><i>💸</i><div>Adelantos para aprobar<small>{{ pending }} pendiente(s)</small></div></a>
      {% endif %}
      {% if u.role == 'admin' and pay_alerts %}
        <a class="todo warn" href="{{ url_for('m_liquidation') }}"><i>🧾</i><div>Liquidación con diferencias<small>{{ pay_alerts }} por revisar</small></div></a>
      {% endif %}
      {% endif %}

      <div class="sec">Mis opciones</div>
      <div class="tiles">
        {% if u.role == 'admin' %}
        <a class="tile" style="--k:#16a34a" href="{{ url_for('caja_index') }}"><i>💵</i>Panel de Caja<small>turnos y ventas</small></a>
        <a class="tile" style="--k:#0ea5e9" href="{{ url_for('m_pora_day') }}"><i>💼</i>Cargar el día<small>en PORÁ</small></a>
        <a class="tile" style="--k:#7c3aed" href="{{ url_for('m_liquidation') }}"><i>🧾</i>Liquidación<small>de haberes</small>{% if pay_alerts %}<span class="badge">{{ pay_alerts }}</span>{% endif %}</a>
        <a class="tile" style="--k:#db2777" href="{{ url_for('m_adv_admin') }}"><i>💸</i>Adelantos<small>para aprobar</small>{% if pending %}<span class="badge">{{ pending }}</span>{% endif %}</a>
        {% endif %}
        {% if is_manager %}
        <a class="tile" style="--k:#db2777" href="{{ url_for('m_consumptions_admin') }}"><i>✅</i>Consumos<small>para aprobar</small>{% if cons_pending %}<span class="badge">{{ cons_pending }}</span>{% endif %}</a>
        {% endif %}
        {% if show_stock %}
        <a class="tile" style="--k:#d9822b" href="{{ url_for('m_stock') }}"><i>🥐</i>Producción<small>cargar</small></a>
        <a class="tile" style="--k:#d9822b" href="{{ url_for('m_waste') }}"><i>🗑</i>Merma<small>horno y mostrador</small></a>
        <a class="tile" style="--k:#d9822b" href="{{ url_for('m_count') }}"><i>📋</i>Conteo<small>de stock</small></a>
        {% endif %}
        {% if u.role == 'user' %}
        <a class="tile" style="--k:#8b5cf6" href="{{ url_for('m_my_hours') }}"><i>⏱</i>Mis horas<small>de la semana</small></a>
        <a class="tile" style="--k:#8b5cf6" href="{{ url_for('m_my_fortnight') }}"><i>💰</i>Mi quincena<small>horas y neto</small></a>
        <a class="tile" style="--k:#8b5cf6" href="{{ url_for('m_my_payslip') }}"><i>📄</i>Mi recibo<small>PDF</small></a>
        <a class="tile" style="--k:#8b5cf6" href="{{ url_for('m_consumptions') }}"><i>🍽</i>Cargar consumo<small>a cuenta</small></a>
        {% endif %}
        <a class="tile" style="--k:#8b5cf6" href="{{ url_for('m_adv_new') }}"><i>💵</i>Pedir adelanto</a>
        <a class="tile" style="--k:#8b5cf6" href="{{ url_for('m_adv_history') }}"><i>🗂</i>Mis adelantos<small>historial</small></a>
        <a class="tile" style="--k:#8b5cf6" href="{{ url_for('m_rrhh') }}"><i>👤</i>RRHH<small>datos y licencias</small></a>
        <a class="tile wide" style="--k:#0f766e" href="{{ url_for('home') }}"><i>🖥</i>Ir al programa completo<small>la versión de la PC</small></a>
      </div>

      {% if not has_pend %}<div class="muted" style="margin-top:12px;">Nada pendiente. 👍</div>{% endif %}

      <details id="install-help" class="muted" style="display:none;margin-top:14px;border:1px dashed rgba(255,255,255,.25);border-radius:14px;padding:10px 12px;">
        <summary style="cursor:pointer;font-size:14px;color:#fff;">📲 Instalar PORA en este celular</summary>
        <ol id="help-android" style="margin:8px 0 0 18px;padding:0;line-height:1.5;">
          <li>Tocá los 3 puntos ⋮ de Chrome, arriba a la derecha.</li>
          <li>Tocá <b>Instalar app</b> o <b>Agregar a la pantalla principal</b>.</li>
          <li>Si dice <b>Abrir app</b>, ya está instalada: buscá el ícono PORA.</li>
        </ol>
        <ol id="help-ios" style="display:none;margin:8px 0 0 18px;padding:0;line-height:1.5;">
          <li>Abrí esta página en <b>Safari</b> (no en Chrome).</li>
          <li>Tocá el botón <b>Compartir</b> (el cuadrado con la flecha hacia arriba).</li>
          <li>Bajá y tocá <b>Agregar a pantalla de inicio</b>, después <b>Agregar</b>.</li>
          <li>Abrí PORA desde ese ícono. Los avisos solo andan así.</li>
        </ol>
      </details>
    </section>

    {# ---------------- PRODUCCIÓN ---------------- #}
    {% if show_stock %}
    <section class="tab" id="t-produccion" data-title="🥖 Producción">
      <div class="sec">Mientras trabajás</div>
      <div class="tiles"><a class="tile wide" style="--k:#d9822b" href="{{ url_for('m_stock') }}"><i>➕</i>Cargar producción<small>kilos, unidades o docenas</small></a></div>
      <div class="sec">Al cierre del turno</div>
      <div class="tiles">
        <a class="tile" style="--k:#d9822b" href="{{ url_for('m_waste', p='HORNO') }}"><i>🔥</i>Merma horno<small>quemado, roto</small></a>
        <a class="tile" style="--k:#d9822b" href="{{ url_for('m_waste', p='MOSTRADOR') }}"><i>🧺</i>Merma mostrador<small>no vendido, vencido</small></a>
      </div>
      <div class="sec">Una vez por semana</div>
      <div class="tiles"><a class="tile wide" style="--k:#d9822b" href="{{ url_for('m_count') }}"><i>📦</i>Conteo de stock<small>{{ supplies_txt }}</small></a></div>
    </section>
    {% endif %}

    {# ---------------- YO ---------------- #}
    <section class="tab" id="t-yo" data-title="👤 Yo">
      {% if u.role == 'user' %}
      <div class="sec">Mi trabajo</div>
      <div class="tiles">
        <a class="tile" style="--k:#8b5cf6" href="{{ url_for('m_my_hours') }}"><i>⏱️</i>Mis horas<small>de la semana</small></a>
        <a class="tile" style="--k:#8b5cf6" href="{{ url_for('m_attendance') }}"><i>📱</i>Marcar<small>asistencia</small></a>
      </div>
      {% endif %}
      <div class="sec">Mi plata</div>
      <div class="tiles">
        {% if u.role == 'user' %}
        <a class="tile" style="--k:#8b5cf6" href="{{ url_for('m_my_fortnight') }}"><i>💵</i>Mi quincena<small>horas y neto</small></a>
        <a class="tile" style="--k:#8b5cf6" href="{{ url_for('m_my_payslip') }}"><i>📄</i>Mi recibo<small>PDF</small></a>
        <a class="tile" style="--k:#8b5cf6" href="{{ url_for('m_consumptions') }}"><i>🍽️</i>Cargar consumo<small>a cuenta</small></a>
        {% endif %}
        <a class="tile" style="--k:#8b5cf6" href="{{ url_for('m_adv_new') }}"><i>💸</i>Pedir adelanto</a>
        <a class="tile" style="--k:#8b5cf6" href="{{ url_for('m_adv_history') }}"><i>🗂️</i>Mis adelantos<small>historial</small></a>
      </div>
      <div class="sec">RRHH</div>
      <div class="tiles">
        <a class="tile wide" style="--k:#8b5cf6" href="{{ url_for('m_rrhh') }}"><i>🪪</i>RRHH{% if u.role == 'user' %} / Mis datos{% endif %}<small>datos, vacaciones y licencias</small></a>
      </div>
      <form method="post" action="{{ url_for('m_logout') }}" style="margin-top:18px;">
        <button class="btn2" type="submit">Cerrar sesión</button>
      </form>
    </section>

    {# ---------------- SUPERVISOR ---------------- #}
    {% if is_manager or u.role == 'admin' %}
    <section class="tab" id="t-super" data-title="⭐ Supervisor">
      <div class="sec">Para aprobar</div>
      <div class="tiles">
        {% if is_manager %}
        <a class="tile" style="--k:#db2777" href="{{ url_for('m_consumptions_admin') }}"><i>✅</i>Consumos{% if cons_pending %}<span class="badge">{{ cons_pending }}</span>{% endif %}<small>{{ cons_pending or 'sin' }} pendiente(s)</small></a>
        {% endif %}
        {% if u.role == 'admin' %}
        <a class="tile" style="--k:#db2777" href="{{ url_for('m_adv_admin') }}"><i>💸</i>Adelantos{% if pending %}<span class="badge">{{ pending }}</span>{% endif %}<small>{{ pending or 'sin' }} pendiente(s)</small></a>
        {% endif %}
      </div>
      {% if is_manager %}
      <div class="sec">Avisos en este celular</div>
      <div class="grid">
        <button class="btn2" type="button" id="push-btn" style="display:none;">Activar avisos en este celular</button>
        <button class="btn2" type="button" id="push-test" style="display:none;">Enviar aviso de prueba</button>
        <div class="muted" id="push-msg"></div>
      </div>
      <script>
(function(){
 var btn=document.getElementById('push-btn'),tst=document.getElementById('push-test'),msg=document.getElementById('push-msg');
 if(!btn||!('serviceWorker' in navigator)||!('PushManager' in window)){
  if(msg && /iPhone|iPad|iPod/.test(navigator.userAgent)){
   msg.textContent='En iPhone, los avisos se activan desde la app: instalá PORA con Safari (ver Inicio) y abrila desde el ícono.';
  }
  return;
 }
 btn.style.display='block'; tst.style.display='block';
 function b64(s){var p='='.repeat((4-s.length%4)%4),b=(s+p).replace(/-/g,'+').replace(/_/g,'/'),r=atob(b),o=new Uint8Array(r.length);for(var i=0;i<r.length;i++){o[i]=r.charCodeAt(i);}return o;}
 function say(t){msg.textContent=t;}
 navigator.serviceWorker.register('/m/sw.js').then(function(reg){
  if(Notification.permission==='granted'){reg.pushManager.getSubscription().then(function(s){if(s){btn.textContent='Avisos activados (tocar para reactivar)';}});}
  btn.onclick=function(){
   Notification.requestPermission().then(function(p){
    if(p!=='granted'){say('Permiso denegado. Activalo en los ajustes del navegador.');return;}
    return fetch('/m/push/key',{credentials:'same-origin'}).then(function(r){return r.json();}).then(function(k){
     return reg.pushManager.subscribe({userVisibleOnly:true,applicationServerKey:b64(k.key)});
    }).then(function(sub){
     return fetch('/m/push/subscribe',{method:'POST',credentials:'same-origin',headers:{'Content-Type':'application/json'},body:JSON.stringify(sub)});
    }).then(function(r){return r.json();}).then(function(j){say(j.ok?'Listo: vas a recibir los avisos en este celular.':'No se pudo activar.');});
   }).catch(function(e){say('Error: '+e.message);});
  };
  tst.onclick=function(){say('Enviando...');fetch('/m/push/test',{method:'POST',credentials:'same-origin'}).then(function(r){return r.json();}).then(function(j){say(j.msg||(j.ok?'Prueba enviada.':'No se pudo enviar.'));}).catch(function(e){say('Error: '+e.message);});};
 });
})();
      </script>
      {% endif %}
    </section>
    {% endif %}

    {# ---------------- ADMIN (sólo admin) ---------------- #}
    {% if u.role == 'admin' %}
    <section class="tab" id="t-admin" data-title="💼 Admin">
      <div class="sec">Caja</div>
      <div class="tiles">
        <a class="tile wide" style="--k:#16a34a" href="{{ url_for('caja_index') }}"><i>💵</i>Panel central de Caja<small>turnos, cierres y ventas</small></a>
      </div>
      <div class="sec">Carga en PORÁ</div>
      <div class="tiles">
        <a class="tile wide" style="--k:#0ea5e9" href="{{ url_for('m_pora_day') }}"><i>💼</i>Cargar el día en PORÁ<small>ganancia real, BNA, saldos y gastos</small></a>
        <a class="tile wide" style="--k:#7c3aed" href="{{ url_for('m_liquidation') }}"><i>🧾</i>Liquidación de Haberes{% if pay_alerts %}<span class="badge">{{ pay_alerts }}</span>{% endif %}<small>estimar horas y controlar diferencias</small></a>
      </div>
      <div class="muted" style="margin-top:10px;">Lo de los turnos lo manda CAJA solo, al cerrar. Acá se completa lo demás.</div>
    </section>
    {% endif %}
  </div>

  <nav class="bar" id="bar">
    <a href="#inicio" data-t="inicio"><i>🏠</i>Inicio</a>
    {% if show_stock %}<a href="#produccion" data-t="produccion"><i>🥖</i>Producción</a>{% endif %}
    <a href="#yo" data-t="yo"><i>👤</i>Yo</a>
    {% if is_manager or u.role == 'admin' %}<a href="#super" data-t="super"><i>⭐</i>Supervisor{% if (cons_pending or 0) + (pending or 0) %} 🔴{% endif %}</a>{% endif %}
    {% if u.role == 'admin' %}<a href="#admin" data-t="admin"><i>💼</i>Admin</a>{% endif %}
  </nav>
  <script>
  (function(){
    function show(){
      var t=(location.hash||'#inicio').slice(1), s=document.getElementById('t-'+t);
      if(!s){t='inicio'; s=document.getElementById('t-inicio');}
      document.querySelectorAll('.tab').forEach(function(e){e.classList.toggle('on', e===s);});
      document.querySelectorAll('#bar a').forEach(function(a){a.classList.toggle('on', a.dataset.t===t);});
      document.getElementById('tab-title').textContent=s.dataset.title;
      window.scrollTo(0,0);
    }
    window.addEventListener('hashchange', show); show();
    setTimeout(function(){
      var standalone = window.matchMedia('(display-mode: standalone)').matches || navigator.standalone;
      if(!standalone && !document.getElementById('install-app')){
        var h=document.getElementById('install-help'); if(h){h.style.display='block';}
        if(/iPhone|iPad|iPod/.test(navigator.userAgent)){
          document.getElementById('help-android').style.display='none';
          document.getElementById('help-ios').style.display='block';
        }
      }
    }, 2500);
  })();
  </script>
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
      <div style="margin-bottom:12px;"><a class="btn2" href="{{ url_for('m_menu') }}">&larr; Volver</a></div>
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
      <div style="margin-bottom:12px;"><a class="btn2" href="{{ url_for('m_menu') }}">&larr; Volver</a></div>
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
      <div style="margin-bottom:12px;"><a class="btn2" href="{{ url_for('m_menu') }}">&larr; Volver</a></div>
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
# REGISTRO CENTRAL DE ASISTENCIA
# ==============================
attendance_service = AttendanceCoreService(
    db=db,
    Attendance=Attendance,
    AttendanceConsumption=AttendanceConsumption,
    RotationConfig=RotationConfig,
    Vacation=Vacation,
    CalendarDay=CalendarDay,
    employees=EMPLOYEES,
    group_a=GROUP_A,
    group_b=GROUP_B,
    jornada_min=JORNADA_MIN,
    saturday_min=SATURDAY_MIN,
    rp_limit_min_per_month=RP_LIMIT_MIN_PER_MONTH,
    rp_limit_min_per_event=RP_LIMIT_MIN_PER_EVENT,
    sick_limit_min_per_month=SICK_LIMIT_MIN_PER_MONTH,
    max_consumos=MAX_CONSUMOS,
    novelty_items=NOVELTY_ITEMS,
    User=User,
    WeeklySchedule=WeeklySchedule,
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
    Attendance=Attendance,
    AttendanceConsumption=AttendanceConsumption,
    RotationConfig=RotationConfig,
    WeeklySchedule=WeeklySchedule,
    Vacation=Vacation,
    EMPLOYEES=EMPLOYEES,
    MAX_CONSUMOS=MAX_CONSUMOS,
    NOVELTY_ITEMS=NOVELTY_ITEMS,
    GROUP_A=GROUP_A,
    GROUP_B=GROUP_B,
    attendance_service=attendance_service,
    BASE_CSS=BASE_CSS,
)

register_push_routes(
    app,
    mobile_login_required=mobile_login_required,
    mobile_current_user=mobile_current_user,
    request=request,
)

register_rrhh_routes(
    app,
    db=db,
    mobile_login_required=mobile_login_required,
    mobile_current_user=mobile_current_user,
    render_template_string=render_template_string,
    request=request,
    redirect=redirect,
    url_for=url_for,
    attendance_service=attendance_service,
    Attendance=Attendance,
    AttendanceConsumption=AttendanceConsumption,
    MOBILE_BASE_CSS=MOBILE_BASE_CSS,
)

register_consumption_routes(
    app,
    db=db,
    mobile_login_required=mobile_login_required,
    mobile_current_user=mobile_current_user,
    render_template_string=render_template_string,
    request=request,
    redirect=redirect,
    url_for=url_for,
    attendance_service=attendance_service,
    Attendance=Attendance,
    AttendanceConsumption=AttendanceConsumption,
    MOBILE_BASE_CSS=MOBILE_BASE_CSS,
    max_consumos=MAX_CONSUMOS,
)
register_role_context(app)
register_pos_routes(app, login_required=login_required, current_user=current_user, BASE_CSS=BASE_CSS,
                    attendance_service=attendance_service)
register_pos_mobile_routes(app, mobile_login_required=mobile_login_required, mobile_current_user=mobile_current_user,
                           MOBILE_BASE_CSS=MOBILE_BASE_CSS)
register_production_routes(app, login_required=login_required, current_user=current_user, BASE_CSS=BASE_CSS)
register_orders_routes(app, login_required=login_required, current_user=current_user, BASE_CSS=BASE_CSS)
register_apps_routes(app, login_required=login_required, current_user=current_user, BASE_CSS=BASE_CSS)
register_production_mobile_routes(app, mobile_login_required=mobile_login_required, mobile_current_user=mobile_current_user,
                                  MOBILE_BASE_CSS=MOBILE_BASE_CSS)

from routes.pora_admin_mobile_routes import register_pora_admin_mobile_routes  # noqa: E402
register_pora_admin_mobile_routes(app, mobile_login_required=mobile_login_required,
                                  mobile_current_user=mobile_current_user, MOBILE_BASE_CSS=MOBILE_BASE_CSS)

from routes.access_routes import register_access_routes  # noqa: E402
register_access_routes(app, current_user=current_user, mobile_current_user=mobile_current_user,
                       AttendanceMark=AttendanceMark, BASE_CSS=BASE_CSS, url_for=url_for)

register_attendance_quick_routes(
    app,
    db=db,
    login_required=login_required,
    mobile_login_required=mobile_login_required,
    mobile_current_user=mobile_current_user,
    render_template_string=render_template_string,
    request=request,
    redirect=redirect,
    url_for=url_for,
    Attendance=Attendance,
    AttendanceMark=AttendanceMark,
    attendance_service=attendance_service,
    BASE_CSS=BASE_CSS,
    MOBILE_BASE_CSS=MOBILE_BASE_CSS,
    WeeklySchedule=WeeklySchedule,
    AttendanceConsumption=AttendanceConsumption,
    current_user=current_user,
    find_user_by_pin=find_user_by_pin,
    qr_secret=app.config.get("SECRET_KEY") or "",
    # Clave opcional para abrir la pantalla del QR sin iniciar sesión:
    # /asistencia/qr?k=<QR_SCREEN_KEY>. Configurarla en Render y en la PC del local.
    qr_screen_key=os.environ.get("QR_SCREEN_KEY", ""),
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
    attendance_service=attendance_service,
    backup_caja_local_y_drive=backup_caja_local_y_drive,
    safe_int=safe_int,
    EMPLOYEES=EMPLOYEES,
    MAX_CONSUMOS=MAX_CONSUMOS,
    NOVELTY_ITEMS=NOVELTY_ITEMS,
    Attendance=Attendance,
    AttendanceConsumption=AttendanceConsumption,
    RotationConfig=RotationConfig,
    WeeklySchedule=WeeklySchedule,
    Vacation=Vacation,
    CalendarDay=CalendarDay,
    User=User,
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
# SINCRONIZACION CAJA -> PORA
# ==============================
caja_pora_sync_service = CajaPoraSyncService(
    db=db,
    Shift=Shift,
    ShiftClose=ShiftClose,
    CashExpense=CashExpense,
    CajaSyncOutbox=CajaSyncOutbox,
    calc_ingreso_neto=caja_calc_ingreso_neto,
    base_url=app.config.get("PORA_SYNC_BASE_URL"),
    token=app.config.get("CAJA_SYNC_TOKEN"),
    start_date=app.config.get("CAJA_SYNC_START_DATE", "2026-08-13"),
    timeout_seconds=app.config.get("PORA_SYNC_TIMEOUT_SECONDS", 2.5),
)

def sync_caja_day_to_pora(day_obj):
    return caja_pora_sync_service.queue_and_try_sync(day_obj)


def sync_caja_range_to_pora(start_obj=None, end_obj=None):
    return caja_pora_sync_service.sync_closed_range(start_obj, end_obj)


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
    LEGACY_CATEGORIES=LEGACY_CATEGORIES,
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
    caja_sync_day_callback=sync_caja_day_to_pora,
    caja_sync_range_callback=sync_caja_range_to_pora,
    caja_sync_start_date=app.config.get("CAJA_SYNC_START_DATE", "2026-08-13"),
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
    host = os.getenv("HOST", "127.0.0.1")
    app.run(host=host, port=port, debug=False)
    