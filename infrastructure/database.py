from __future__ import annotations

from collections.abc import Iterable

from flask import Flask
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from extensions import db
from models import User


def is_sqlite(app: Flask) -> bool:
    """Indica si la aplicacion esta configurada para usar SQLite."""
    uri = (app.config.get("SQLALCHEMY_DATABASE_URI") or "").lower()
    return uri.startswith("sqlite:")


def table_columns(app: Flask, table: str) -> list[str]:
    """Devuelve las columnas de una tabla SQLite mediante PRAGMA.

    En otros motores se conserva el comportamiento historico: lista vacia.
    """
    if not is_sqlite(app):
        return []

    with db.engine.begin() as conn:
        rows = conn.exec_driver_sql(f"PRAGMA table_info({table})").fetchall()
    return [row[1] for row in rows]


def ensure_columns_shift(app: Flask) -> None:
    """Agrega columnas historicas faltantes en la tabla ``shift``."""
    if is_sqlite(app):
        columns = table_columns(app, "shift")
        with db.engine.begin() as conn:
            if "sales_pya" not in columns:
                conn.exec_driver_sql("ALTER TABLE shift ADD COLUMN sales_pya INTEGER DEFAULT 0")
            if "sales_rappi" not in columns:
                conn.exec_driver_sql("ALTER TABLE shift ADD COLUMN sales_rappi INTEGER DEFAULT 0")
            if "sales_bna" not in columns:
                conn.exec_driver_sql("ALTER TABLE shift ADD COLUMN sales_bna INTEGER DEFAULT 0")
            if "sales_apps" not in columns:
                conn.exec_driver_sql("ALTER TABLE shift ADD COLUMN sales_apps INTEGER DEFAULT 0")
            if "delivery_data_json" not in columns:
                conn.exec_driver_sql("ALTER TABLE shift ADD COLUMN delivery_data_json TEXT")
            if "hour_shift" not in columns:
                conn.exec_driver_sql("ALTER TABLE shift ADD COLUMN hour_shift TEXT")
            if "hour_in" not in columns:
                conn.exec_driver_sql("ALTER TABLE shift ADD COLUMN hour_in TEXT")
            if "hour_out" not in columns:
                conn.exec_driver_sql("ALTER TABLE shift ADD COLUMN hour_out TEXT")
        return

    with db.engine.begin() as conn:
        conn.exec_driver_sql("ALTER TABLE shift ADD COLUMN IF NOT EXISTS sales_pya INTEGER DEFAULT 0;")
        conn.exec_driver_sql("ALTER TABLE shift ADD COLUMN IF NOT EXISTS sales_rappi INTEGER DEFAULT 0;")
        conn.exec_driver_sql("ALTER TABLE shift ADD COLUMN IF NOT EXISTS sales_bna INTEGER DEFAULT 0;")
        conn.exec_driver_sql("ALTER TABLE shift ADD COLUMN IF NOT EXISTS sales_apps INTEGER DEFAULT 0;")
        conn.exec_driver_sql("ALTER TABLE shift ADD COLUMN IF NOT EXISTS delivery_data_json TEXT;")
        conn.exec_driver_sql("ALTER TABLE shift ADD COLUMN IF NOT EXISTS hour_shift VARCHAR(10);")
        conn.exec_driver_sql("ALTER TABLE shift ADD COLUMN IF NOT EXISTS hour_in VARCHAR(5);")
        conn.exec_driver_sql("ALTER TABLE shift ADD COLUMN IF NOT EXISTS hour_out VARCHAR(5);")


def ensure_columns_shift_close(app: Flask) -> None:
    """Agrega columnas historicas faltantes en ``shift_close`` (SQLite)."""
    columns = table_columns(app, "shift_close")
    with db.engine.connect() as conn:
        if "close_ok" not in columns:
            conn.exec_driver_sql("ALTER TABLE shift_close ADD COLUMN close_ok INTEGER DEFAULT 1")
        if "edited_by" not in columns:
            conn.exec_driver_sql("ALTER TABLE shift_close ADD COLUMN edited_by TEXT")
        if "edited_at" not in columns:
            conn.exec_driver_sql("ALTER TABLE shift_close ADD COLUMN edited_at DATETIME")
        if "edit_reason" not in columns:
            conn.exec_driver_sql("ALTER TABLE shift_close ADD COLUMN edit_reason TEXT")
        if "edit_count" not in columns:
            conn.exec_driver_sql("ALTER TABLE shift_close ADD COLUMN edit_count INTEGER DEFAULT 0")
        if "ending_calc" not in columns:
            conn.exec_driver_sql("ALTER TABLE shift_close ADD COLUMN ending_calc INTEGER DEFAULT 0")


def ensure_columns_user_mobile(app: Flask) -> None:
    """Agrega las columnas de autenticacion PIN movil que falten."""
    if is_sqlite(app):
        columns = table_columns(app, "user")
        with db.engine.begin() as conn:
            if "mobile_pin_hash" not in columns:
                conn.exec_driver_sql("ALTER TABLE user ADD COLUMN mobile_pin_hash TEXT")
            if "mobile_pin_fingerprint" not in columns:
                conn.exec_driver_sql("ALTER TABLE user ADD COLUMN mobile_pin_fingerprint TEXT")
            if "mobile_pin_attempts" not in columns:
                conn.exec_driver_sql("ALTER TABLE user ADD COLUMN mobile_pin_attempts INTEGER DEFAULT 0")
            if "mobile_pin_locked_until" not in columns:
                conn.exec_driver_sql("ALTER TABLE user ADD COLUMN mobile_pin_locked_until DATETIME")
        return

    with db.engine.begin() as conn:
        conn.exec_driver_sql('ALTER TABLE "user" ADD COLUMN IF NOT EXISTS mobile_pin_hash VARCHAR(255);')
        conn.exec_driver_sql('ALTER TABLE "user" ADD COLUMN IF NOT EXISTS mobile_pin_fingerprint VARCHAR(64);')
        conn.exec_driver_sql('ALTER TABLE "user" ADD COLUMN IF NOT EXISTS mobile_pin_attempts INTEGER DEFAULT 0;')
        conn.exec_driver_sql('ALTER TABLE "user" ADD COLUMN IF NOT EXISTS mobile_pin_locked_until TIMESTAMP;')
        conn.exec_driver_sql(
            'CREATE UNIQUE INDEX IF NOT EXISTS ux_user_mobile_pin_fingerprint '
            'ON "user"(mobile_pin_fingerprint) '
            'WHERE mobile_pin_fingerprint IS NOT NULL;'
        )


def ensure_columns_attendance(app: Flask) -> None:
    """Agrega columnas historicas faltantes en ``attendance`` (SQLite)."""
    columns = table_columns(app, "attendance")
    with db.engine.connect() as conn:
        if "group_code" not in columns:
            conn.exec_driver_sql("ALTER TABLE attendance ADD COLUMN group_code TEXT")
        if "mode" not in columns:
            conn.exec_driver_sql("ALTER TABLE attendance ADD COLUMN mode TEXT DEFAULT 'AUTO'")
        if "novelty" not in columns:
            conn.exec_driver_sql("ALTER TABLE attendance ADD COLUMN novelty TEXT")
        if "novelty_minutes" not in columns:
            conn.exec_driver_sql("ALTER TABLE attendance ADD COLUMN novelty_minutes INTEGER")
        if "notes" not in columns:
            conn.exec_driver_sql("ALTER TABLE attendance ADD COLUMN notes TEXT")


def seed_users(employees: Iterable[str], admins: Iterable[str]) -> None:
    """Crea usuarios faltantes de forma idempotente."""
    try:
        existing = {row[0] for row in User.query.with_entities(User.username).all()}
        for name in employees:
            if name not in existing:
                db.session.add(User(username=name, role="user"))
        for name in admins:
            if name not in existing:
                db.session.add(User(username=name, role="admin"))
        db.session.commit()
    except IntegrityError:
        db.session.rollback()


def init_db(app: Flask, employees: Iterable[str], admins: Iterable[str]) -> None:
    """Inicializa esquema, tablas, compatibilidad historica y usuarios base."""
    with app.app_context():
        if not is_sqlite(app):
            db.session.execute(text("CREATE SCHEMA IF NOT EXISTS caja"))
            db.session.commit()

        db.create_all()
        ensure_columns_user_mobile(app)
        ensure_columns_shift(app)
        if is_sqlite(app):
            ensure_columns_shift_close(app)
            ensure_columns_attendance(app)
        seed_users(employees, admins)
