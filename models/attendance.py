from __future__ import annotations

from datetime import date, datetime

from extensions import db


class Attendance(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    day = db.Column(db.Date, nullable=False)
    employee = db.Column(db.String(50), nullable=False)

    group_code = db.Column(db.String(1))
    mode = db.Column(db.String(10), default="AUTO")  # AUTO / MANUAL

    morning_in = db.Column(db.String(5))
    morning_out = db.Column(db.String(5))
    afternoon_in = db.Column(db.String(5))
    afternoon_out = db.Column(db.String(5))

    novelty = db.Column(db.String(40))
    novelty_minutes = db.Column(db.Integer)
    notes = db.Column(db.String(200))

    __table_args__ = (
        db.UniqueConstraint("day", "employee", name="uq_att_day_emp"),
    )


class AttendanceConsumption(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    attendance_id = db.Column(
        db.Integer,
        db.ForeignKey("attendance.id"),
        nullable=False,
    )
    idx = db.Column(db.Integer, nullable=False)
    item = db.Column(db.String(120))
    amount = db.Column(db.Integer)

    __table_args__ = (
        db.UniqueConstraint("attendance_id", "idx", name="uq_attcons_att_idx"),
    )


class AttendanceMark(db.Model):
    """Marca de entrada o salida hecha por el propio colaborador.

    Se guarda aparte de Attendance para conservar la hora exacta, el origen y
    el orden de las marcas aunque luego un administrador corrija el día.
    """

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("user.id"), nullable=False)
    employee = db.Column(db.String(50), nullable=False)
    day = db.Column(db.Date, nullable=False, index=True)
    slot = db.Column(db.String(15), nullable=False)  # morning_in, morning_out, ...
    marked_at = db.Column(db.DateTime, nullable=False)  # hora local Argentina
    source = db.Column(db.String(10), nullable=False, default="MOBILE")
    created_at = db.Column(db.DateTime, default=datetime.utcnow)

    __table_args__ = (
        db.UniqueConstraint("user_id", "day", "slot", name="uq_attmark_user_day_slot"),
    )


class RotationConfig(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    week0_map = db.Column(db.String(500))
    created_by = db.Column(db.String(50))
    created_at = db.Column(db.DateTime, default=datetime.utcnow)


class ScheduleTemplate(db.Model):
    """Horario modelo con nombre (ej. 'Cortado', 'Horario verano').

    Se elige en la pantalla de horarios semanales para no tipear las horas.
    Turno 2 vacío = horario corrido.
    """

    __tablename__ = "schedule_template"

    id = db.Column(db.Integer, primary_key=True)
    name = db.Column(db.String(60), nullable=False, unique=True)
    in1 = db.Column(db.String(5), nullable=False)
    out1 = db.Column(db.String(5), nullable=False)
    in2 = db.Column(db.String(5))
    out2 = db.Column(db.String(5))
    sort = db.Column(db.Integer, nullable=False, default=0)
    created_at = db.Column(db.DateTime, default=datetime.utcnow)


class PayProfile(db.Model):
    """Datos de sueldo de un colaborador: antigüedad y si es supervisor."""

    __tablename__ = "pay_profile"

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("user.id"), nullable=False, unique=True)
    seniority_years = db.Column(db.Integer, nullable=False, default=0)
    is_supervisor = db.Column(db.Boolean, nullable=False, default=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


class PayRaise(db.Model):
    """Aumento general del valor hora, con fecha de vigencia (porcentaje)."""

    __tablename__ = "pay_raise"

    id = db.Column(db.Integer, primary_key=True)
    effective = db.Column(db.Date, nullable=False)
    percent = db.Column(db.Float, nullable=False)
    created_at = db.Column(db.DateTime, default=datetime.utcnow)


class PaySetting(db.Model):
    """Valores generales de sueldo (ej. valor hora base)."""

    __tablename__ = "pay_setting"

    key = db.Column(db.String(40), primary_key=True)
    value = db.Column(db.String(60), nullable=False)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


class PayEstimate(db.Model):
    """Horas estimadas de un dia que se pago por adelantado en la liquidacion.

    La quincena paga estas horas (no las reales). Cuando el dia real se carga,
    la diferencia (y los consumos del dia) se ajusta en la quincena siguiente
    o se salda antes.
    """

    __tablename__ = "pay_estimate"

    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("user.id"), nullable=False)
    day = db.Column(db.Date, nullable=False)
    minutes = db.Column(db.Integer, nullable=False, default=0)
    status = db.Column(db.String(10), nullable=False, default="OPEN")  # OPEN / SETTLED
    settled_on = db.Column(db.Date)
    created_at = db.Column(db.DateTime, default=datetime.utcnow)
    updated_at = db.Column(db.DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    __table_args__ = (
        db.UniqueConstraint("user_id", "day", name="uq_pay_estimate_user_day"),
    )


class WeeklySchedule(db.Model):
    """Horario esperado de un colaborador para un día concreto."""

    id = db.Column(db.Integer, primary_key=True)
    employee_id = db.Column(
        db.Integer,
        db.ForeignKey("user.id"),
        nullable=False,
    )
    day = db.Column(db.Date, nullable=False)
    layout = db.Column(db.String(10), nullable=False)  # CORTADO / CORRIDO

    morning_in = db.Column(db.String(5))
    morning_out = db.Column(db.String(5))
    afternoon_in = db.Column(db.String(5))
    afternoon_out = db.Column(db.String(5))

    created_at = db.Column(db.DateTime, default=datetime.utcnow)
    updated_at = db.Column(
        db.DateTime,
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
    )

    __table_args__ = (
        db.UniqueConstraint(
            "employee_id",
            "day",
            name="uq_weekly_schedule_employee_day",
        ),
    )


class Vacation(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    employee = db.Column(db.String(50), nullable=False)
    start_day = db.Column(db.Date, nullable=False)
    end_day = db.Column(db.Date, nullable=False)


class PaidLeave(db.Model):
    """Licencia paga por un rango de días (paternidad, casamiento, duelo...).

    Cada día del rango queda en Attendance con la novedad 'Licencia paga' y el
    motivo en notas; esta tabla guarda el rango para listarlo y borrarlo.
    """
    __tablename__ = "paid_leave"
    id = db.Column(db.Integer, primary_key=True)
    employee = db.Column(db.String(50), nullable=False)
    start_day = db.Column(db.Date, nullable=False)
    end_day = db.Column(db.Date, nullable=False)
    reason = db.Column(db.String(120))


class ConsumptionRequest(db.Model):
    """Consumo cargado por el colaborador desde el celular, a aprobar por un supervisor."""
    __tablename__ = "consumption_request"
    id = db.Column(db.Integer, primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("user.id"), nullable=False)
    employee = db.Column(db.String(50), nullable=False)
    day = db.Column(db.Date, nullable=False)
    item = db.Column(db.String(80), nullable=False)
    amount = db.Column(db.Integer, nullable=False)
    status = db.Column(db.String(10), nullable=False, default="PENDING")  # PENDING / APPROVED / REJECTED
    created_at = db.Column(db.DateTime, default=datetime.utcnow)
    decided_by = db.Column(db.String(50))
    decided_at = db.Column(db.DateTime)
    comment = db.Column(db.String(150))


class AttendanceReview(db.Model):
    """Día revisado por un supervisor en la carga semanal: ya no se marca para revisar."""
    __tablename__ = "attendance_review"
    __table_args__ = (db.UniqueConstraint("employee", "day", name="uq_attendance_review"),)
    id = db.Column(db.Integer, primary_key=True)
    employee = db.Column(db.String(50), nullable=False)
    day = db.Column(db.Date, nullable=False)
    reviewed_by = db.Column(db.String(50))
    reviewed_at = db.Column(db.DateTime, default=datetime.utcnow)


class CalendarDay(db.Model):
    id = db.Column(db.Integer, primary_key=True)
    day = db.Column(db.Date, unique=True, nullable=False)
    holiday_type = db.Column(db.String(20))  # "", LABORABLE, NO_LABORABLE
