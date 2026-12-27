from __future__ import annotations

import os
import sys
from pathlib import Path

from dotenv import load_dotenv
from flask import Flask


load_dotenv()


class Config:
    """Valores generales que no dependen de la ubicación de la base."""

    SECRET_KEY = os.environ.get("SECRET_KEY", "dev-local-caja")
    SQLALCHEMY_TRACK_MODIFICATIONS = False
    # Integración unidireccional CAJA -> PORÁ.
    PORA_SYNC_BASE_URL = os.environ.get("PORA_SYNC_BASE_URL", "")
    CAJA_SYNC_TOKEN = os.environ.get("CAJA_SYNC_TOKEN", "")
    CAJA_SYNC_START_DATE = os.environ.get("CAJA_SYNC_START_DATE", "2026-08-13")
    PORA_SYNC_TIMEOUT_SECONDS = float(os.environ.get("PORA_SYNC_TIMEOUT_SECONDS", "2.5"))
    # Carga desde el celular (admin): PORÁ en Render puede tardar en despertar.
    PORA_ADMIN_TIMEOUT_SECONDS = float(os.environ.get("PORA_ADMIN_TIMEOUT_SECONDS", "20"))


def project_base_dir() -> Path:
    """Directorio raíz del programa en ejecución normal."""
    return Path(__file__).resolve().parent


def resource_path(relative_path: str) -> str:
    """Resuelve recursos tanto en código fuente como en el ejecutable."""
    if getattr(sys, "frozen", False):
        return str(Path(sys._MEIPASS) / relative_path)
    return str(project_base_dir() / relative_path)


def _normalize_database_url(database_url: str) -> str:
    if database_url.startswith("postgres://"):
        return database_url.replace("postgres://", "postgresql://", 1)
    return database_url


def _sqlite_absolute_uri(database_url: str, base_dir: Path) -> tuple[str, str]:
    relative_or_absolute = database_url.replace("sqlite:///", "", 1)
    database_file = Path(relative_or_absolute)

    if not database_file.is_absolute():
        database_file = base_dir / database_file

    database_file = database_file.resolve()
    database_file.parent.mkdir(parents=True, exist_ok=True)

    return f"sqlite:///{database_file}", str(database_file)


def resolve_database(base_dir: str | Path | None = None) -> tuple[str, str]:
    """Devuelve (SQLALCHEMY_DATABASE_URI, DB_PATH) sin depender de Flask."""
    root = Path(base_dir).resolve() if base_dir is not None else project_base_dir()
    database_url = os.environ.get("DATABASE_URL")

    if database_url:
        normalized = _normalize_database_url(database_url)

        if normalized.lower().startswith("sqlite:///"):
            return _sqlite_absolute_uri(normalized, root)

        return normalized, normalized

    if getattr(sys, "frozen", False):
        program_data = Path(os.environ.get("PROGRAMDATA", r"C:\ProgramData"))
        database_file = program_data / "PORA" / "instance" / "caja.db"
    else:
        database_file = root / "instance" / "caja.db"

    database_file.parent.mkdir(parents=True, exist_ok=True)
    database_file = database_file.resolve()

    return f"sqlite:///{database_file}", str(database_file)


def configure_app(app: Flask, base_dir: str | Path | None = None) -> Flask:
    """Centraliza la configuración sin crear la aplicación Flask."""
    database_uri, database_path = resolve_database(base_dir)

    app.config["SECRET_KEY"] = os.environ.get(
        "SECRET_KEY",
        Config.SECRET_KEY,
    )
    app.config["SQLALCHEMY_DATABASE_URI"] = database_uri
    app.config["SQLALCHEMY_TRACK_MODIFICATIONS"] = False
    app.config["PORA_SYNC_BASE_URL"] = os.environ.get("PORA_SYNC_BASE_URL", Config.PORA_SYNC_BASE_URL)
    app.config["CAJA_SYNC_TOKEN"] = os.environ.get("CAJA_SYNC_TOKEN", Config.CAJA_SYNC_TOKEN)
    app.config["CAJA_SYNC_START_DATE"] = os.environ.get("CAJA_SYNC_START_DATE", Config.CAJA_SYNC_START_DATE)
    app.config["PORA_SYNC_TIMEOUT_SECONDS"] = float(
        os.environ.get("PORA_SYNC_TIMEOUT_SECONDS", str(Config.PORA_SYNC_TIMEOUT_SECONDS))
    )
    app.config["PORA_ADMIN_TIMEOUT_SECONDS"] = float(
        os.environ.get("PORA_ADMIN_TIMEOUT_SECONDS", str(Config.PORA_ADMIN_TIMEOUT_SECONDS))
    )
    app.config["DB_PATH"] = database_path

    if database_uri.lower().startswith("postgresql://"):
        app.config["SQLALCHEMY_ENGINE_OPTIONS"] = {
            "connect_args": {"options": "-c search_path=caja"}
        }
    else:
        app.config.pop("SQLALCHEMY_ENGINE_OPTIONS", None)

    return app
