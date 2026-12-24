"""Perfiles de acceso: admin, supervisor y colaborador.

El supervisor es un colaborador (role "user") que marca asistencia y cobra como
los demás. Se identifica con la casilla "Supervisor" de Quincena -> Valor hora
(PayProfile.is_supervisor), la misma que suma el 20 % al valor hora.
"""
from __future__ import annotations

from functools import wraps

from flask import abort, redirect, request, session, url_for

from extensions import db


def is_supervisor(user) -> bool:
    if user is None or (user.role or "") != "user" or not int(user.is_active or 0):
        return False
    from models.attendance import PayProfile  # import tardío: evita ciclos

    try:
        p = PayProfile.query.filter_by(user_id=user.id).first()
    except Exception:  # noqa: BLE001 - tabla todavía no creada
        db.session.rollback()
        return False
    return bool(p and p.is_supervisor)


def can_manage_attendance(user) -> bool:
    """Admin o supervisor: horarios, carga diaria/semanal, detalle y configuración."""
    return bool(user is not None and ((user.role or "") == "admin" or is_supervisor(user)))


def role_label(user) -> str:
    if user is None:
        return ""
    if (user.role or "") == "admin":
        return "admin"
    return "supervisor" if is_supervisor(user) else "colaborador"


def manager_required(fn):
    """Sólo admin o supervisor. Un colaborador va a su quincena."""
    from models.user import User

    @wraps(fn)
    def wrapper(*args, **kwargs):
        uid = session.get("user_id")
        user = db.session.get(User, uid) if uid else None
        if user is None:
            return redirect(url_for("login", next=request.path))
        if not can_manage_attendance(user):
            if request.method == "GET" and "attendance_fortnight" in _endpoints():
                return redirect(url_for("attendance_fortnight"))
            abort(403)
        return fn(*args, **kwargs)

    return wrapper


def manager_ids() -> list[int]:
    """Ids de admins y supervisores activos (para avisos)."""
    from models.attendance import PayProfile
    from models.user import User

    ids = [u.id for u in User.query.filter_by(role="admin", is_active=1).all()]
    try:
        sup = (
            db.session.query(User.id)
            .join(PayProfile, PayProfile.user_id == User.id)
            .filter(User.role == "user", User.is_active == 1, PayProfile.is_supervisor.is_(True))
            .all()
        )
        ids += [r[0] for r in sup]
    except Exception:  # noqa: BLE001
        db.session.rollback()
    return ids


def register_role_context(app) -> None:
    """Pone can_manage (admin o supervisor) en todas las plantillas de la PC."""
    from models.user import User

    @app.context_processor
    def _inject_can_manage():
        try:
            uid = session.get("user_id")
            user = db.session.get(User, uid) if uid else None
        except Exception:  # noqa: BLE001
            user = None
        return {"can_manage": can_manage_attendance(user)}


def admin_only(fn):
    from models.user import User

    @wraps(fn)
    def wrapper(*args, **kwargs):
        uid = session.get("user_id")
        user = db.session.get(User, uid) if uid else None
        if user is None:
            return redirect(url_for("login", next=request.path))
        if (user.role or "") != "admin":
            abort(403)
        return fn(*args, **kwargs)

    return wrapper


def _endpoints():
    from flask import current_app

    return current_app.view_functions
