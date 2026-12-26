from __future__ import annotations

import os
from collections.abc import Callable
from functools import wraps
from typing import Any

from flask import (
    abort,
    current_app,
    redirect,
    render_template_string,
    request,
    send_from_directory,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

from extensions import db
from models import User


BackupCallback = Callable[[], Any]


def current_user():
    """Devuelve el usuario autenticado en la interfaz web principal."""
    user_id = session.get("user_id")
    return db.session.get(User, user_id) if user_id else None


def login_required(fn):
    """Protege rutas de la interfaz web principal."""
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not current_user():
            return redirect(url_for("login", next=request.path))
        return fn(*args, **kwargs)

    return wrapper


def admin_required(fn):
    """Restringe una ruta a usuarios administradores."""
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = current_user()
        if not user or user.role != "admin":
            abort(403)
        return fn(*args, **kwargs)

    return wrapper


def register_core_routes(
    app,
    *,
    base_css: str,
    backup_callback: BackupCallback,
) -> None:
    """Registra autenticación, panel y rutas básicas en la app central."""
    LOGIN_HTML = """
    <!doctype html>
    <html lang="es">
    <head><meta charset="utf-8"><title>Login</title>
    """ + base_css + """
    <style>
      body{max-width:420px;}
      input,select,button{padding:10px;font-size:14px;width:100%;margin:6px 0}
      .card{border:1px solid #ddd;border-radius:12px;padding:16px;background:#fafafa}
      .err{color:#842029}
      .holiday-bg{background:#ffe3ec;}
      .holiday-bg table tr{background:#fff;}
    </style>
    </head>
    <body>
    <div class="card">
      <h2 style="margin-top:0">Ingresar</h2>
      {% if err %}<p class="err"><b>{{err}}</b></p>{% endif %}
      <form method="post">
        <label>Usuario</label>
        <select name="username" required>
          {% for u in users %}
            <option value="{{u}}">{{u}}</option>
          {% endfor %}
        </select>
        <label>Contrasena</label>
        <input type="password" name="password" required>
        <button class="btn">Entrar</button>
      </form>
      <p class="muted">Primera vez: configura tu contrasena.</p>
      <p><a href="{{ url_for('setup_password') }}">Configurar contrasena</a></p>
    </div>
    </body>
    </html>
    """

    SETUP_HTML = """
    <!doctype html>
    <html lang="es">
    <head><meta charset="utf-8"><title>Configurar contrasena</title>
    """ + base_css + """
    <style>
      body{max-width:480px;}
      input,select,button{padding:10px;font-size:14px;width:100%;margin:6px 0}
      .card{border:1px solid #ddd;border-radius:12px;padding:16px;background:#fafafa}
      .err{color:#842029}
      .ok{color:#0f5132}
      .holiday-bg{background:#ffe3ec;}
      .holiday-bg table tr{background:#fff;}
    </style>
    </head>
    <body>
    <div class="card">
      <h2 style="margin-top:0">Configurar contrasena</h2>
      {% if err %}<p class="err"><b>{{err}}</b></p>{% endif %}
      {% if msg %}<p class="ok"><b>{{msg}}</b></p>{% endif %}
      <form method="post">
        <label>Usuario</label>
        <select name="username" required>
          {% for u in users %}
            <option value="{{u}}">{{u}}</option>
          {% endfor %}
        </select>
        <label>Nueva contrasena</label>
        <input type="password" name="p1" required>
        <label>Confirmar contrasena</label>
        <input type="password" name="p2" required>
        <button class="btn">Guardar</button>
      </form>
      <p><a href="{{ url_for('login') }}">Volver a login</a></p>
    </div>
    </body>
    </html>
    """

    HOME_HTML = """

    <!doctype html>
    <html lang="es">
    <head>
      <meta charset="utf-8">
      <title>PORA - Panel</title>
      <link rel="manifest" href="/static/manifest.json">
      <meta name="theme-color" content="#000000">
      <link rel="icon" href="/static/icon-192.png">
      """ + base_css + """
      <style>
        body{max-width:980px;}
        .brand{display:flex; gap:14px; align-items:center; flex-wrap:wrap;}
        .brand img{height:70px; border-radius:10px;}
        .cards{display:grid; grid-template-columns:repeat(3, minmax(220px, 1fr)); gap:14px; margin-top:18px;}
        @media (max-width: 820px){ .cards{grid-template-columns:1fr;} }
        a.card{border:1px solid #ddd; border-radius:14px; padding:16px; color:#111; background:#fafafa; display:block;}
        a.card:hover{background:#f0f0f0;}
        .t{font-size:18px; font-weight:bold; margin:0 0 6px;}
        .d{color:#555; margin:0; font-size:13px; line-height:1.35;}
        .holiday-bg{background:#ffe3ec;}
      .holiday-bg table tr{background:#fff;}
    </style>
    </head>
    <body>
      <div class="top">
        <div class="brand">
          <img src="{{ url_for('static', filename='img/pora_logo.png') }}" alt="PORA">
          <div>
            <h1 style="margin:0;">PORA - Panel</h1>
            <div class="muted">Usuario: <b>{{username}}</b> ({{role}})</div>
          </div>
        </div>
        <div><a class="btn" href="{{ url_for('logout') }}">Salir</a></div>
      </div>

      <div class="cards">
        <a class="card" href="{{ url_for('caja_index') }}">
          <p class="t">Control de Caja</p>
          <p class="d">Turnos, cierres, edicion, export e import.</p>
        </a>

        <a class="card" href="{{ url_for('asistencia') }}">
          <p class="t">Asistencia</p>
          <p class="d">Carga diaria + resumen + export + import.</p>
        </a>

        {% if show_pos %}
        <a class="card" href="{{ url_for('pos_index') }}">
          <p class="t">Ventas</p>
          <p class="d">Mostrador: balanza, lector de códigos y botones rápidos.</p>
        </a>
        {% endif %}

        <a class="card" href="{{ url_for('stock') }}">
          <p class="t">Control de Stock</p>
          <p class="d">En construccion.</p>
        </a>
  
        <a class="card" href="{{ url_for('m_login') }}">
          <p class="t">PORA Mobile</p>
          <p class="d">Portal movil (PIN): adelantos, asistencia (futuro), stock (futuro).</p>
        </a>

        {% if role == 'admin' %}
        <a class="card" href="{{ url_for('admin_pin_mobile') }}">
          <p class="t">PIN Mobile</p>
          <p class="d">Asignar / cambiar PIN de acceso para el portal movil.</p>
        </a>
        {% endif %}

        <a class="card" href="{{ url_for('wholesale_index') }}">
          <p class="t">Mayoristas</p>
          <p class="d">Clientes, productos, pedidos y entregas mayoristas.</p>
        </a>

      </div>
    </body>
    </html>
    """

    @app.route("/health")
    def health():
        return "ok"

    @app.route("/favicon.ico")
    def favicon():
        return send_from_directory(
            os.path.join(current_app.static_folder, "img"),
            "favicon.ico",
        )

    @app.route("/login", methods=["GET", "POST"])
    def login():
        users = [
            user.username
            for user in User.query
            .filter_by(is_active=1)
            .order_by(User.username.asc())
            .all()
        ]
        err = None

        if request.method == "POST":
            username = (request.form.get("username") or "").strip()
            password = request.form.get("password") or ""
            user = User.query.filter_by(username=username, is_active=1).first()

            if not user or not user.password_hash:
                err = "Usuario no configurado. Configura tu contrasena primero."
            elif not check_password_hash(user.password_hash, password):
                err = "Contrasena incorrecta."
            else:
                session["user_id"] = user.id
                from routes.access_routes import log_access
                log_access(user, "PC", "LOGIN")
                destination = request.args.get("next") or url_for("home")
                return redirect(destination)

        return render_template_string(LOGIN_HTML, users=users, err=err)

    @app.route("/setup", methods=["GET", "POST"])
    def setup_password():
        users = [
            user.username
            for user in User.query
            .filter_by(is_active=1)
            .order_by(User.username.asc())
            .all()
        ]
        err = None
        msg = None

        if request.method == "POST":
            username = (request.form.get("username") or "").strip()
            password_1 = request.form.get("p1") or ""
            password_2 = request.form.get("p2") or ""

            if password_1 != password_2:
                err = "Las contrasenas no coinciden."
            elif len(password_1) < 4:
                err = "Contrasena demasiado corta (minimo 4)."
            else:
                user = User.query.filter_by(
                    username=username,
                    is_active=1,
                ).first()

                if not user:
                    err = "Usuario invalido."
                else:
                    user.password_hash = generate_password_hash(password_1)
                    db.session.commit()
                    backup_callback()
                    msg = "Contrasena guardada. Ya podes ingresar."

        return render_template_string(
            SETUP_HTML,
            users=users,
            err=err,
            msg=msg,
        )

    @app.route("/logout")
    def logout():
        session.pop("user_id", None)
        return redirect(url_for("login"))

    @app.route("/")
    @login_required
    def home():
        from services.pos_service import can_use_pos
        from services.roles import role_label

        user = current_user()
        return render_template_string(
            HOME_HTML,
            username=user.username,
            role=role_label(user),
            show_pos=can_use_pos(user),
        )

    @app.route("/stock")
    @login_required
    def stock():
        return "<h2>Stock (en construccion)</h2><p><a href='/'>Volver</a></p>"
